package tests

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/suite"
)

const (
	testNodeID       = "node-integration-test"
	requestTolerance = 0.25
)

func TestGeneratorIntegrationSuite(t *testing.T) {
	suite.Run(t, new(GeneratorIntegrationSuite))
}

type GeneratorIntegrationSuite struct {
	suite.Suite

	repoRoot    string
	composeFile string
	projectName string
	brokerAddr  string
	brokerPort  int
}

func (s *GeneratorIntegrationSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("skipping generator integration suite in short mode")
	}

	if _, err := exec.LookPath("docker-compose"); err != nil {
		s.T().Skip("docker-compose is required for generator integration suite")
	}

	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	s.Require().NoError(err)
	s.repoRoot = repoRoot
	s.composeFile = filepath.Join(repoRoot, "deploy", "compose", "docker-compose.kafka.yml")
	s.projectName = fmt.Sprintf("loadnode-gen-%d", time.Now().UnixNano())

	port, err := reservePort()
	s.Require().NoError(err)
	s.brokerPort = port
	s.brokerAddr = fmt.Sprintf("127.0.0.1:%d", port)
	s.T().Logf("setup: compose=%s project=%s broker=%s", s.composeFile, s.projectName, s.brokerAddr)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	s.T().Log("starting Kafka broker with docker-compose")
	s.Require().NoError(s.runCompose(ctx, "up", "-d"))
	s.T().Log("waiting for Kafka broker readiness")
	s.Require().NoError(s.waitForBroker(90 * time.Second))
	s.T().Log("Kafka broker is ready")
}

func (s *GeneratorIntegrationSuite) TearDownSuite() {
	if s.composeFile == "" {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	s.T().Log("stopping Kafka broker and removing volumes")
	if err := s.runCompose(ctx, "down", "-v", "--remove-orphans"); err != nil {
		s.T().Logf("docker-compose down failed: %v", err)
	}
}

// ────────────────────────── test cases ──────────────────────────

func (s *GeneratorIntegrationSuite) TestUniformProfile() {
	s.runProfileTest("testdata/uniform_profile.json")
}

func (s *GeneratorIntegrationSuite) TestSteppedProfile() {
	s.runProfileTest("testdata/stepped_profile.json")
}

func (s *GeneratorIntegrationSuite) TestLinearRampProfile() {
	s.runProfileTest("testdata/linear_ramp_profile.json")
}

// ────────────────────────── core test logic ──────────────────────────

func (s *GeneratorIntegrationSuite) runProfileTest(profilePath string) {
	t := s.T()

	mock := newMockTargetService(t)
	t.Logf("mock target service started at %s", mock.URL())

	assignment := s.loadAssignment(profilePath, mock.URL())
	expected := expectedRequestCount(assignment)
	profileMethod := assignment.Configuration.Tasks[0].Methods[0]
	t.Logf("loaded assignment runID=%s method=%s profile=%s expectedRequests=%.0f",
		assignment.RunID, profileMethod.Method,
		profileMethod.LoadProfile.ProfileType, expected)

	topic := fmt.Sprintf("gen.test.%d", time.Now().UnixNano())
	groupID := fmt.Sprintf("gen-group-%d", time.Now().UnixNano())

	reader, err := loadnode.NewKafkaReader(loadnode.KafkaReaderConfig{
		Brokers: []string{s.brokerAddr},
		Topic:   topic,
		GroupID: groupID,
	})
	s.Require().NoError(err)
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	sm := loadnode.NewStateMachine()
	gen := loadnode.NewGenerator(loadnode.GeneratorConfig{Concurrency: 32})
	node := loadnode.NewNode(loadnode.NodeConfig{
		NodeID:       testNodeID,
		BaseCtx:      ctx,
		StateMachine: sm,
		Generator:    gen,
	})

	worker, err := loadnode.NewWorker(loadnode.WorkerConfig{
		NodeID:       testNodeID,
		Reader:       reader,
		StateMachine: sm,
		Preparer:     loadnode.NewDefaultPreparer(node),
	})
	s.Require().NoError(err)

	// 1. Publish assignment to Kafka
	s.publishAssignment(ctx, topic, assignment)
	t.Log("assignment published to Kafka")

	// 2. Worker reads, prepares, transitions to ready
	s.Require().NoError(worker.PollOnce(ctx))
	t.Log("worker consumed and prepared the assignment")

	snap := sm.Snapshot()
	s.Equal(loadnode.StateReady, snap.State, "state machine should be in ready state after preparation")
	s.Equal(assignment.RunID, snap.RunID)

	// 3. Start load generation
	s.Require().NoError(node.StartTest())
	t.Log("load generation started")

	// 4. Wait for generation to complete
	s.waitForState(sm, loadnode.StateFinished, 30*time.Second)
	t.Log("load generation finished")

	// 5. Verify request volume
	metrics := gen.Metrics()
	mockCount := mock.TotalRequests()

	t.Logf("results: generator.totalRequests=%d mock.totalRequests=%d generator.errors=%d",
		metrics.TotalRequests, mockCount, metrics.TotalErrors)
	for code, count := range metrics.StatusCodes {
		t.Logf("  HTTP %d: %d requests", code, count)
	}

	s.Equal(mockCount, metrics.TotalRequests,
		"mock service request count must match generator total requests")

	s.Zero(metrics.TotalErrors, "expected zero errors from generator")

	if metrics.TotalRequests > 0 {
		s.Equal(metrics.TotalRequests, metrics.StatusCodes[200],
			"all requests should have received HTTP 200")
	}

	s.assertRequestCount(expected, float64(metrics.TotalRequests))

	// 6. Verify request shape via mock recordings
	s.Equal(mock.TotalRequests(), mock.MethodCount(profileMethod.Method),
		"every request must use the configured HTTP method %s", profileMethod.Method)

	recorded := mock.Recorded()
	s.NotEmpty(recorded, "mock service should have recorded at least one request")

	sample := recorded[0]
	s.Equal(profileMethod.Method, sample.Method)

	for _, h := range profileMethod.Headers {
		s.NotEmpty(sample.Headers.Get(h.Name),
			"expected header %q to be present in recorded request", h.Name)
	}

	if profileMethod.Method != "GET" {
		s.NotEmpty(sample.Body,
			"non-GET requests should carry a body")
		s.True(json.Valid(sample.Body),
			"request body should be valid JSON")
	}

	t.Logf("request shape verified: method=%s headers=%d bodyLen=%d",
		sample.Method, len(sample.Headers), len(sample.Body))
}

// ────────────────────────── helpers ──────────────────────────

func (s *GeneratorIntegrationSuite) loadAssignment(path, targetURL string) loadnode.Assignment {
	data, err := os.ReadFile(path)
	s.Require().NoError(err, "failed to read profile file: %s", path)

	var assignment loadnode.Assignment
	s.Require().NoError(json.Unmarshal(data, &assignment), "failed to unmarshal profile: %s", path)

	assignment.RunID = fmt.Sprintf("%s-%d", assignment.RunID, time.Now().UnixNano())
	assignment.TargetNodeIDs = []string{testNodeID}
	assignment.PublishedAt = time.Now().UTC()

	for i := range assignment.Configuration.Tasks {
		assignment.Configuration.Tasks[i].URL = targetURL
	}

	s.Require().NoError(assignment.Validate(), "assignment validation failed after patching URL")

	return assignment
}

func (s *GeneratorIntegrationSuite) publishAssignment(ctx context.Context, topic string, assignment loadnode.Assignment) {
	payload, err := json.Marshal(assignment)
	s.Require().NoError(err)

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(s.brokerAddr),
		Topic:                  topic,
		AllowAutoTopicCreation: true,
		RequiredAcks:           kafka.RequireAll,
	}
	defer writer.Close()

	var lastErr error
	for attempt := 0; attempt < 15; attempt++ {
		s.T().Logf("publish attempt=%d runID=%s topic=%s", attempt+1, assignment.RunID, topic)
		lastErr = writer.WriteMessages(ctx, kafka.Message{
			Key:   []byte(assignment.RunID),
			Value: payload,
		})
		if lastErr == nil {
			s.T().Logf("assignment published on attempt=%d", attempt+1)
			return
		}
		s.T().Logf("publish attempt=%d failed: %v", attempt+1, lastErr)
		time.Sleep(2 * time.Second)
	}

	s.Require().NoError(lastErr, "failed to publish assignment after all retries")
}

func (s *GeneratorIntegrationSuite) waitForState(sm *loadnode.StateMachine, target loadnode.State, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		snap := sm.Snapshot()
		if snap.State == target {
			return
		}
		if snap.State == loadnode.StateFailed {
			s.FailNow(fmt.Sprintf("state machine unexpectedly entered failed state: %s", snap.LastError))
		}
		time.Sleep(100 * time.Millisecond)
	}
	current := sm.Snapshot()
	s.FailNow(fmt.Sprintf("timed out waiting for state %s (current: %s, runID: %s)",
		target, current.State, current.RunID))
}

func (s *GeneratorIntegrationSuite) assertRequestCount(expected, actual float64) {
	margin := expected * requestTolerance
	if margin < 5 {
		margin = 5
	}
	lower := expected - margin
	upper := expected + margin

	s.T().Logf("request count assertion: actual=%.0f expected=%.0f tolerance=%.0f%% range=[%.0f, %.0f]",
		actual, expected, requestTolerance*100, lower, upper)

	s.GreaterOrEqual(actual, lower,
		fmt.Sprintf("request count %.0f is below expected range [%.0f, %.0f]", actual, lower, upper))
	s.LessOrEqual(actual, upper,
		fmt.Sprintf("request count %.0f is above expected range [%.0f, %.0f]", actual, lower, upper))
}

// ────────────────────────── infrastructure ──────────────────────────

func (s *GeneratorIntegrationSuite) runCompose(ctx context.Context, args ...string) error {
	cmdArgs := []string{"-f", s.composeFile, "-p", s.projectName}
	cmdArgs = append(cmdArgs, args...)
	s.T().Logf("running docker-compose %s", strings.Join(cmdArgs, " "))

	cmd := exec.CommandContext(ctx, "docker-compose", cmdArgs...)
	cmd.Dir = s.repoRoot
	cmd.Env = append(os.Environ(), fmt.Sprintf("KAFKA_EXTERNAL_PORT=%d", s.brokerPort))

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker-compose %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}

	return nil
}

func (s *GeneratorIntegrationSuite) waitForBroker(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	attempt := 0
	for time.Now().Before(deadline) {
		attempt++
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := kafka.DialContext(ctx, "tcp", s.brokerAddr)
		if err == nil {
			_, err = conn.ReadPartitions()
			conn.Close()
		}
		cancel()

		if err == nil {
			s.T().Logf("Kafka broker reachable after %d probe(s)", attempt)
			return nil
		}

		if attempt == 1 || attempt%5 == 0 {
			s.T().Logf("Kafka readiness probe %d failed: %v", attempt, err)
		}
		time.Sleep(2 * time.Second)
	}

	return fmt.Errorf("kafka broker at %s did not become ready within %s", s.brokerAddr, timeout)
}

// ────────────────────────── mock target service ──────────────────────────

// mockTargetService simulates the HTTP service that receives generated load.
// It records every incoming request so the test can verify both the total
// traffic volume and the shape of individual requests (method, headers, body).
type mockTargetService struct {
	server       *httptest.Server
	totalCount   atomic.Int64
	methodCounts sync.Map // HTTP method (string) -> *atomic.Int64

	mu       sync.Mutex
	recorded []recordedRequest
}

type recordedRequest struct {
	Method  string
	Path    string
	Query   string
	Headers http.Header
	Body    []byte
	Time    time.Time
}

func newMockTargetService(t testing.TB) *mockTargetService {
	t.Helper()
	m := &mockTargetService{}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockTargetService) handle(w http.ResponseWriter, r *http.Request) {
	m.totalCount.Add(1)

	val, _ := m.methodCounts.LoadOrStore(r.Method, &atomic.Int64{})
	val.(*atomic.Int64).Add(1)

	body, _ := io.ReadAll(r.Body)

	m.mu.Lock()
	m.recorded = append(m.recorded, recordedRequest{
		Method:  r.Method,
		Path:    r.URL.Path,
		Query:   r.URL.RawQuery,
		Headers: r.Header.Clone(),
		Body:    body,
		Time:    time.Now(),
	})
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprint(w, `{"status":"ok"}`)
}

func (m *mockTargetService) URL() string          { return m.server.URL }
func (m *mockTargetService) TotalRequests() int64  { return m.totalCount.Load() }

func (m *mockTargetService) MethodCount(method string) int64 {
	val, ok := m.methodCounts.Load(method)
	if !ok {
		return 0
	}
	return val.(*atomic.Int64).Load()
}

func (m *mockTargetService) Recorded() []recordedRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedRequest, len(m.recorded))
	copy(out, m.recorded)
	return out
}

// ────────────────────────── standalone helpers ──────────────────────────

func expectedRequestCount(assignment loadnode.Assignment) float64 {
	var total float64
	for _, task := range assignment.Configuration.Tasks {
		for _, m := range task.Methods {
			total += expectedMethodRequests(m.LoadProfile)
		}
	}
	return total
}

func expectedMethodRequests(p loadnode.LoadProfile) float64 {
	switch p.ProfileType {
	case "uniform":
		return *p.TargetRPS * *p.DurationSeconds

	case "stepped":
		total := 0.0
		for i := 0; i < *p.StepCount; i++ {
			var rps float64
			if *p.StepCount == 1 {
				rps = *p.StartRPS
			} else {
				rps = *p.StartRPS + (*p.EndRPS-*p.StartRPS)*float64(i)/float64(*p.StepCount-1)
			}
			total += rps * *p.StepWidthSeconds
		}
		return total

	case "linear_ramp":
		avg := (*p.StartRPS + *p.EndRPS) / 2.0
		total := avg * *p.RampDurationSeconds
		if p.HoldDurationSeconds != nil {
			total += *p.EndRPS * *p.HoldDurationSeconds
		}
		return total

	default:
		return 0
	}
}

func reservePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()

	return listener.Addr().(*net.TCPAddr).Port, nil
}

package loadnode_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode"
	"github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/suite"
)

func TestWorkerIntegrationSuite(t *testing.T) {
	suite.Run(t, new(WorkerIntegrationSuite))
}

type WorkerIntegrationSuite struct {
	suite.Suite

	repoRoot    string
	composeFile string
	projectName string
	brokerAddr  string
	brokerPort  int
}

func (s *WorkerIntegrationSuite) SetupSuite() {
	if testing.Short() {
		s.T().Skip("skipping Kafka integration suite in short mode")
	}

	if _, err := exec.LookPath("docker-compose"); err != nil {
		s.T().Skip("docker-compose is required for Kafka integration suite")
	}

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	s.Require().NoError(err)
	s.repoRoot = repoRoot
	s.composeFile = filepath.Join(repoRoot, "deploy", "compose", "docker-compose.kafka.yml")
	s.projectName = fmt.Sprintf("loadnode-kafka-%d", time.Now().UnixNano())

	port, err := reservePort()
	s.Require().NoError(err)
	s.brokerPort = port
	s.brokerAddr = fmt.Sprintf("127.0.0.1:%d", port)
	s.T().Logf("setup suite: compose file=%s, project=%s, broker=%s", s.composeFile, s.projectName, s.brokerAddr)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	s.T().Log("starting Kafka broker with docker-compose")
	s.Require().NoError(s.runCompose(ctx, "up", "-d"))
	s.T().Log("waiting for Kafka broker to become ready")
	s.Require().NoError(s.waitForBroker(90 * time.Second))
	s.T().Log("Kafka broker is ready")
}

func (s *WorkerIntegrationSuite) TearDownSuite() {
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

func (s *WorkerIntegrationSuite) TestWorkerConsumesAssignmentFromKafka() {
	topic := fmt.Sprintf("loadnode.assignments.%d", time.Now().UnixNano())
	groupID := fmt.Sprintf("loadnode-group-%d", time.Now().UnixNano())
	nodeID := "node-a"
	s.T().Logf("starting test with topic=%s, groupID=%s, nodeID=%s", topic, groupID, nodeID)

	reader, err := loadnode.NewKafkaReader(loadnode.KafkaReaderConfig{
		Brokers: []string{s.brokerAddr},
		Topic:   topic,
		GroupID: groupID,
	})
	s.Require().NoError(err)
	defer reader.Close()
	s.T().Log("Kafka reader created")

	stateMachine := loadnode.NewStateMachine()
	preparedAssignments := make(chan loadnode.Assignment, 1)

	worker, err := loadnode.NewWorker(loadnode.WorkerConfig{
		NodeID:       nodeID,
		Reader:       reader,
		StateMachine: stateMachine,
		Preparer: loadnode.PreparerFunc(func(ctx context.Context, assignment loadnode.Assignment) error {
			preparedAssignments <- assignment
			return nil
		}),
	})
	s.Require().NoError(err)
	s.T().Log("load node worker created")

	assignment := sampleAssignment(nodeID)
	s.T().Logf("prepared sample assignment: runID=%s, tasks=%d", assignment.RunID, len(assignment.Configuration.Tasks))

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s.Require().NoError(publishAssignment(ctx, s.T(), s.brokerAddr, topic, assignment))
	s.T().Log("assignment published to Kafka")
	s.Require().NoError(worker.PollOnce(ctx))
	s.T().Log("worker consumed one Kafka message")

	prepared := waitPreparedAssignment(ctx, s.T(), preparedAssignments)
	s.T().Logf("preparer invoked for runID=%s", prepared.RunID)
	s.Equal(assignment.RunID, prepared.RunID)
	s.Len(prepared.Configuration.Tasks, 1)
	s.Equal("uniform", prepared.Configuration.Tasks[0].Methods[0].LoadProfile.ProfileType)

	snapshot := stateMachine.Snapshot()
	s.T().Logf("state machine snapshot: state=%s, runID=%s, lastError=%q", snapshot.State, snapshot.RunID, snapshot.LastError)
	s.Equal(loadnode.StateReady, snapshot.State)
	s.Equal(assignment.RunID, snapshot.RunID)
	s.Empty(snapshot.LastError)
	if s.NotNil(snapshot.Assignment) {
		s.Equal(assignment.RunID, snapshot.Assignment.RunID)
		s.Equal("Login scenario", snapshot.Assignment.Configuration.Tasks[0].Description)
	}
}

func (s *WorkerIntegrationSuite) TestWorkerDoesNotReadNextAssignmentWhileCurrentTaskIsActive() {
	topic := fmt.Sprintf("loadnode.assignments.%d", time.Now().UnixNano())
	groupID := fmt.Sprintf("loadnode-group-%d", time.Now().UnixNano())
	nodeID := "node-a"
	s.T().Logf("starting busy-worker test with topic=%s, groupID=%s, nodeID=%s", topic, groupID, nodeID)

	reader, err := loadnode.NewKafkaReader(loadnode.KafkaReaderConfig{
		Brokers: []string{s.brokerAddr},
		Topic:   topic,
		GroupID: groupID,
	})
	s.Require().NoError(err)
	defer reader.Close()
	s.T().Log("Kafka reader created")

	stateMachine := loadnode.NewStateMachine()
	preparedAssignments := make(chan loadnode.Assignment, 2)

	worker, err := loadnode.NewWorker(loadnode.WorkerConfig{
		NodeID:       nodeID,
		Reader:       reader,
		StateMachine: stateMachine,
		Preparer: loadnode.PreparerFunc(func(ctx context.Context, assignment loadnode.Assignment) error {
			preparedAssignments <- assignment
			return nil
		}),
	})
	s.Require().NoError(err)
	s.T().Log("load node worker created")

	firstAssignment := sampleAssignment(nodeID)
	secondAssignment := sampleAssignment(nodeID)
	secondAssignment.RunID = firstAssignment.RunID + "-next"
	s.T().Logf("prepared two assignments: first=%s second=%s", firstAssignment.RunID, secondAssignment.RunID)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s.Require().NoError(publishAssignment(ctx, s.T(), s.brokerAddr, topic, firstAssignment))
	s.Require().NoError(worker.PollOnce(ctx))
	firstPrepared := waitPreparedAssignment(ctx, s.T(), preparedAssignments)
	s.Equal(firstAssignment.RunID, firstPrepared.RunID)
	s.T().Logf("first assignment moved worker to ready: runID=%s", firstPrepared.RunID)

	firstSnapshot := stateMachine.Snapshot()
	s.Equal(loadnode.StateReady, firstSnapshot.State)
	s.Equal(firstAssignment.RunID, firstSnapshot.RunID)

	s.Require().NoError(publishAssignment(ctx, s.T(), s.brokerAddr, topic, secondAssignment))
	s.T().Log("second assignment published while first assignment is still active")

	err = worker.PollOnce(ctx)
	s.ErrorIs(err, loadnode.ErrActiveAssignmentInProgress)
	s.T().Log("worker refused to read from Kafka because it already has an active assignment")

	select {
	case unexpected := <-preparedAssignments:
		s.FailNow(fmt.Sprintf("unexpected assignment was prepared while worker was busy: %s", unexpected.RunID))
	default:
	}

	busySnapshot := stateMachine.Snapshot()
	s.Equal(loadnode.StateReady, busySnapshot.State)
	s.Equal(firstAssignment.RunID, busySnapshot.RunID)

	s.Require().NoError(stateMachine.Start())
	s.Require().NoError(stateMachine.Finish())
	s.T().Logf("first assignment completed: runID=%s", firstAssignment.RunID)

	s.Require().NoError(worker.PollOnce(ctx))
	secondPrepared := waitPreparedAssignment(ctx, s.T(), preparedAssignments)
	s.Equal(secondAssignment.RunID, secondPrepared.RunID)
	s.T().Logf("second assignment was read only after worker became idle: runID=%s", secondPrepared.RunID)

	finalSnapshot := stateMachine.Snapshot()
	s.Equal(loadnode.StateReady, finalSnapshot.State)
	s.Equal(secondAssignment.RunID, finalSnapshot.RunID)
	s.Empty(finalSnapshot.LastError)
}

func (s *WorkerIntegrationSuite) TestWorkerRunConsumesAssignmentWhenTopicAppearsLater() {
	topic := fmt.Sprintf("loadnode.assignments.%d", time.Now().UnixNano())
	groupID := fmt.Sprintf("loadnode-group-%d", time.Now().UnixNano())
	nodeID := "node-a"
	s.T().Logf("starting delayed-topic test with topic=%s, groupID=%s, nodeID=%s", topic, groupID, nodeID)

	reader, err := loadnode.NewKafkaReader(loadnode.KafkaReaderConfig{
		Brokers: []string{s.brokerAddr},
		Topic:   topic,
		GroupID: groupID,
	})
	s.Require().NoError(err)
	defer reader.Close()

	stateMachine := loadnode.NewStateMachine()
	preparedAssignments := make(chan loadnode.Assignment, 1)

	worker, err := loadnode.NewWorker(loadnode.WorkerConfig{
		NodeID:       nodeID,
		Reader:       reader,
		StateMachine: stateMachine,
		Preparer: loadnode.PreparerFunc(func(ctx context.Context, assignment loadnode.Assignment) error {
			preparedAssignments <- assignment
			return nil
		}),
	})
	s.Require().NoError(err)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- worker.Run(ctx)
	}()

	time.Sleep(3 * time.Second)

	assignment := sampleAssignment(nodeID)
	s.Require().NoError(publishAssignment(ctx, s.T(), s.brokerAddr, topic, assignment))

	prepared := waitPreparedAssignment(ctx, s.T(), preparedAssignments)
	s.Equal(assignment.RunID, prepared.RunID)

	snapshot := stateMachine.Snapshot()
	s.Equal(loadnode.StateReady, snapshot.State)
	s.Equal(assignment.RunID, snapshot.RunID)

	cancel()

	select {
	case err := <-runErrCh:
		s.NoError(err)
	case <-time.After(5 * time.Second):
		s.FailNow("worker.Run did not stop after context cancellation")
	}
}

func (s *WorkerIntegrationSuite) runCompose(ctx context.Context, args ...string) error {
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

func (s *WorkerIntegrationSuite) waitForBroker(timeout time.Duration) error {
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
			s.T().Logf("Kafka broker is reachable after %d probe(s)", attempt)
			return nil
		}

		if attempt == 1 || attempt%5 == 0 {
			s.T().Logf("Kafka readiness probe %d failed: %v", attempt, err)
		}
		time.Sleep(2 * time.Second)
	}

	return fmt.Errorf("kafka broker at %s did not become ready within %s", s.brokerAddr, timeout)
}

func publishAssignment(ctx context.Context, logger testing.TB, brokerAddr, topic string, assignment loadnode.Assignment) error {
	logger.Helper()

	payload, err := json.Marshal(assignment)
	if err != nil {
		return fmt.Errorf("marshal assignment: %w", err)
	}

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokerAddr),
		Topic:                  topic,
		AllowAutoTopicCreation: true,
		RequiredAcks:           kafka.RequireAll,
	}
	defer writer.Close()

	var lastErr error
	for attempt := 0; attempt < 15; attempt++ {
		logger.Logf("publishing assignment attempt=%d runID=%s topic=%s", attempt+1, assignment.RunID, topic)
		lastErr = writer.WriteMessages(ctx, kafka.Message{
			Key:   []byte(assignment.RunID),
			Value: payload,
		})
		if lastErr == nil {
			logger.Logf("assignment published successfully on attempt=%d", attempt+1)
			return nil
		}

		logger.Logf("publish attempt=%d failed: %v", attempt+1, lastErr)
		time.Sleep(2 * time.Second)
	}

	return fmt.Errorf("publish assignment: %w", lastErr)
}

func waitPreparedAssignment(ctx context.Context, logger testing.TB, assignments <-chan loadnode.Assignment) loadnode.Assignment {
	logger.Helper()

	select {
	case assignment := <-assignments:
		return assignment
	case <-ctx.Done():
		logger.Fatal("timed out waiting for prepared assignment")
		return loadnode.Assignment{}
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

func sampleAssignment(nodeID string) loadnode.Assignment {
	targetRPS := 50.0
	durationSeconds := 15.0

	return loadnode.Assignment{
		RunID:         fmt.Sprintf("run-%d", time.Now().UnixNano()),
		Version:       "v1",
		Attempt:       1,
		PublishedAt:   time.Now().UTC(),
		TargetNodeIDs: []string{nodeID},
		Configuration: loadnode.LoadConfiguration{
			Tasks: []loadnode.Task{
				{
					Name:        "login",
					Description: "Login scenario",
					URL:         "https://example.com/login",
					Methods: []loadnode.Method{
						{
							Method: "POST",
							Body:   json.RawMessage(`{"username":"demo","password":"secret"}`),
							Headers: []loadnode.Header{
								{Name: "Content-Type", Value: "application/json"},
							},
							LoadProfile: loadnode.LoadProfile{
								ProfileType:     "uniform",
								TargetRPS:       &targetRPS,
								DurationSeconds: &durationSeconds,
							},
						},
					},
				},
			},
		},
	}
}

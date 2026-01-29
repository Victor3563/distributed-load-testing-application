//go:build integration

package kafka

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
	kafkago "github.com/segmentio/kafka-go"
)

func TestAssignmentProducerPublishesExpectedAssignment(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping Kafka producer integration test in short mode")
	}
	if _, err := exec.LookPath("docker-compose"); err != nil {
		t.Skip("docker-compose is required for Kafka producer integration test")
	}

	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	composeFile := filepath.Join(repoRoot, "deploy", "compose", "docker-compose.kafka.yml")
	projectName := fmt.Sprintf("controller-kafka-%d", time.Now().UnixNano())

	port, err := reservePort()
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	brokerAddr := fmt.Sprintf("127.0.0.1:%d", port)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if err := runCompose(ctx, repoRoot, composeFile, projectName, port, "up", "-d"); err != nil {
		t.Fatalf("docker-compose up: %v", err)
	}
	defer func() {
		downCtx, downCancel := context.WithTimeout(context.Background(), time.Minute)
		defer downCancel()
		_ = runCompose(downCtx, repoRoot, composeFile, projectName, port, "down", "-v", "--remove-orphans")
	}()

	if err := waitForBroker(brokerAddr, 90*time.Second); err != nil {
		t.Fatalf("wait for broker: %v", err)
	}

	topic := fmt.Sprintf("controller.assignments.%d", time.Now().UnixNano())
	producer, err := NewAssignmentProducer(Config{
		Brokers: []string{brokerAddr},
		Topic:   topic,
	})
	if err != nil {
		t.Fatalf("NewAssignmentProducer() error = %v", err)
	}
	defer producer.Close()

	assignment := loadnode.Assignment{
		RunID:               "run-integration-1",
		Version:             "v1",
		Attempt:             1,
		PublishedAt:         time.Now().UTC().Truncate(time.Second),
		ReadyTimeoutSeconds: 45,
		TargetNodeIDs:       []string{"node-a"},
		Configuration: loadnode.LoadConfiguration{
			Tasks: []loadnode.Task{
				{
					Name:        "login",
					Description: "login flow",
					URL:         "https://example.com/login",
					Methods: []loadnode.Method{
						{
							Method:  "POST",
							Body:    json.RawMessage(`{"username":"demo"}`),
							Headers: []loadnode.Header{{Name: "Content-Type", Value: "application/json"}},
							LoadProfile: loadnode.LoadProfile{
								ProfileType:     "uniform",
								TargetRPS:       float64Ptr(10),
								DurationSeconds: float64Ptr(5),
							},
						},
					},
				},
			},
		},
	}

	if err := producer.PublishAssignment(ctx, assignment); err != nil {
		t.Fatalf("PublishAssignment() error = %v", err)
	}

	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     []string{brokerAddr},
		Topic:       topic,
		GroupID:     fmt.Sprintf("controller-producer-test-%d", time.Now().UnixNano()),
		StartOffset: kafkago.FirstOffset,
		MaxWait:     2 * time.Second,
	})
	defer reader.Close()

	msgCtx, msgCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer msgCancel()

	message, err := reader.FetchMessage(msgCtx)
	if err != nil {
		t.Fatalf("FetchMessage() error = %v", err)
	}

	if string(message.Key) != assignment.RunID {
		t.Fatalf("message key = %q, want %q", string(message.Key), assignment.RunID)
	}

	var got loadnode.Assignment
	if err := json.Unmarshal(message.Value, &got); err != nil {
		t.Fatalf("unmarshal assignment: %v", err)
	}

	if got.RunID != assignment.RunID {
		t.Fatalf("got.RunID = %q, want %q", got.RunID, assignment.RunID)
	}
	if len(got.TargetNodeIDs) != 1 || got.TargetNodeIDs[0] != "node-a" {
		t.Fatalf("unexpected target nodes: %#v", got.TargetNodeIDs)
	}
	if got.Configuration.Tasks[0].Name != "login" {
		t.Fatalf("unexpected task name: %q", got.Configuration.Tasks[0].Name)
	}
}

func runCompose(ctx context.Context, repoRoot, composeFile, projectName string, brokerPort int, args ...string) error {
	cmdArgs := []string{"-f", composeFile, "-p", projectName}
	cmdArgs = append(cmdArgs, args...)

	cmd := exec.CommandContext(ctx, "docker-compose", cmdArgs...)
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), fmt.Sprintf("KAFKA_EXTERNAL_PORT=%d", brokerPort))

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker-compose %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(output)))
	}
	return nil
}

func waitForBroker(brokerAddr string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := kafkago.DialContext(ctx, "tcp", brokerAddr)
		if err == nil {
			_, err = conn.ReadPartitions()
			conn.Close()
		}
		cancel()

		if err == nil {
			return nil
		}

		time.Sleep(2 * time.Second)
	}

	return fmt.Errorf("kafka broker at %s did not become ready within %s", brokerAddr, timeout)
}

func reservePort() (int, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer listener.Close()

	return listener.Addr().(*net.TCPAddr).Port, nil
}

func float64Ptr(v float64) *float64 {
	return &v
}

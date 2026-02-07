package main

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/httpapi"
)

func TestCLIToHTTPTestControllerHandlerE2E(t *testing.T) {
	server := httptest.NewServer(newE2EControllerServer(t))
	defer server.Close()

	configPath := writeTempYAMLConfig(t)

	runOutput := captureStdout(t, func() {
		err := run([]string{
			"run",
			"--file", configPath,
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--actor", "victor",
		})
		if err != nil {
			t.Fatalf("run submit error = %v", err)
		}
	})
	if !strings.Contains(runOutput, "run id: run-e2e") {
		t.Fatalf("unexpected run output %q", runOutput)
	}

	listOutput := captureStdout(t, func() {
		err := run([]string{
			"runs", "list",
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--output", "json",
		})
		if err != nil {
			t.Fatalf("runs list error = %v", err)
		}
	})
	if !strings.Contains(listOutput, `"id":"run-e2e"`) {
		t.Fatalf("unexpected list output %q", listOutput)
	}

	getOutput := captureStdout(t, func() {
		err := run([]string{
			"runs", "get",
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--run-id", "run-e2e",
		})
		if err != nil {
			t.Fatalf("runs get error = %v", err)
		}
	})
	if !strings.Contains(getOutput, "run id: run-e2e") {
		t.Fatalf("unexpected get output %q", getOutput)
	}

	resultsOutput := captureStdout(t, func() {
		err := run([]string{
			"runs", "results",
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--run-id", "run-e2e",
		})
		if err != nil {
			t.Fatalf("runs results error = %v", err)
		}
	})
	if !strings.Contains(resultsOutput, "result available: true") {
		t.Fatalf("unexpected results output %q", resultsOutput)
	}
}

func newE2EControllerServer(t *testing.T) http.Handler {
	t.Helper()

	loadProfile := controllerapi.LoadProfile{}
	if err := loadProfile.FromUniformLoadProfile(controllerapi.UniformLoadProfile{
		TargetRps:       10,
		DurationSeconds: 5,
	}); err != nil {
		t.Fatalf("prepare load profile: %v", err)
	}

	handler := httpapi.NewHandler(e2eServiceStub{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			if requestedBy != "victor" {
				t.Fatalf("requestedBy = %q, want %q", requestedBy, "victor")
			}
			return controllerapi.LoadConfigurationResponse{
				RunId: "run-e2e",
				Tasks: []string{"task-e2e"},
			}, "run-e2e", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			return controllerapi.ListRunsResponse{
				Limit: 50,
				Runs: []controllerapi.RunSummary{
					{
						Id:                "run-e2e",
						Status:            controllerapi.RunStatusValidated,
						ConfigurationHash: "hash-e2e",
						TaskCount:         1,
						CreatedAt:         mustParseRFC3339(t, "2026-03-28T10:00:00Z"),
					},
				},
			}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			return controllerapi.RunDetailsResponse{
				Id:                   runID,
				Status:               controllerapi.RunStatusValidated,
				ConfigurationVersion: "v1",
				TaskCount:            1,
				ExpectedNodeCount:    0,
				SelectedNodeCount:    0,
				Metadata:             controllerapi.JsonObject{"source": "e2e"},
				ResultSummary:        controllerapi.JsonObject{},
				Configuration: controllerapi.LoadConfigurationRequest{
					Tasks: []controllerapi.Task{
						{
							Name:        "task",
							Description: "desc",
							Url:         "https://example.com",
							Methods: []controllerapi.Method{
								{
									Method:      controllerapi.GET,
									Body:        map[string]any{},
									Headers:     []controllerapi.Header{},
									LoadProfile: loadProfile,
								},
							},
						},
					},
				},
				CreatedAt: mustParseRFC3339(t, "2026-03-28T10:00:00Z"),
			}, nil
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			totalRequests := int64(100)
			finalStatus := controllerapi.RunStatusFinished
			return controllerapi.RunResultsResponse{
				RunId:           runID,
				Status:          controllerapi.RunStatusFinished,
				ResultAvailable: true,
				FinalStatus:     &finalStatus,
				TotalRequests:   &totalRequests,
				Summary:         controllerapi.JsonObject{"rps": float64(20)},
				Artifacts:       controllerapi.JsonObject{},
				NodeResults:     []controllerapi.NodeRunResult{},
			}, nil
		},
	})

	return controllerapi.HandlerWithOptions(handler, controllerapi.StdHTTPServerOptions{
		BaseRouter: http.NewServeMux(),
		Middlewares: []controllerapi.MiddlewareFunc{
			httpapi.LoggingMiddleware(log.New(io.Discard, "", 0)),
			httpapi.APIKeyMiddleware("secret"),
		},
	})
}

type e2eServiceStub struct {
	loadConfigurationFunc func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error)
	listRunsFunc          func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error)
	getRunFunc            func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error)
	getRunResultsFunc     func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error)
	registerHeartbeatFunc func(ctx context.Context, nodeID string, req controllerapi.HeartbeatUpdate, sourceIP string) error
	updateNodeStatusFunc  func(ctx context.Context, nodeID string, req controllerapi.StatusUpdate) error
	startRunFunc          func(ctx context.Context, runID string) (controllerapi.StartRunResponse, error)
}

func (s e2eServiceStub) LoadConfiguration(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
	return s.loadConfigurationFunc(ctx, req, requestedBy)
}

func (s e2eServiceStub) ListRuns(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
	return s.listRunsFunc(ctx, limit)
}

func (s e2eServiceStub) GetRun(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
	return s.getRunFunc(ctx, runID)
}

func (s e2eServiceStub) GetRunResults(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
	return s.getRunResultsFunc(ctx, runID)
}

func (s e2eServiceStub) RegisterNodeHeartbeat(ctx context.Context, nodeID string, req controllerapi.HeartbeatUpdate, sourceIP string) error {
	if s.registerHeartbeatFunc == nil {
		return nil
	}
	return s.registerHeartbeatFunc(ctx, nodeID, req, sourceIP)
}

func (s e2eServiceStub) UpdateNodeStatus(ctx context.Context, nodeID string, req controllerapi.StatusUpdate) error {
	if s.updateNodeStatusFunc == nil {
		return nil
	}
	return s.updateNodeStatusFunc(ctx, nodeID, req)
}

func (s e2eServiceStub) StartRun(ctx context.Context, runID string) (controllerapi.StartRunResponse, error) {
	if s.startRunFunc == nil {
		return controllerapi.StartRunResponse{}, nil
	}
	return s.startRunFunc(ctx, runID)
}

func writeTempYAMLConfig(t *testing.T) string {
	t.Helper()

	dir := t.TempDir()
	path := filepath.Join(dir, "config.yaml")
	content := `tasks:
  - name: task
    description: desc
    url: https://example.com
    methods:
      - method: GET
        body: {}
        headers: []
        loadProfile:
          profileType: uniform
          targetRps: 10
          durationSeconds: 5
`
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write temp yaml: %v", err)
	}
	return path
}

func mustParseRFC3339(t *testing.T, value string) time.Time {
	t.Helper()

	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatalf("parse time %q: %v", value, err)
	}
	return parsed
}

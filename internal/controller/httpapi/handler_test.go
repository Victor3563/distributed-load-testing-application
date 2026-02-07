package httpapi

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/service"
)

type stubHandlerLoadConfigurationService struct {
	loadConfigurationFunc  func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error)
	listRunsFunc           func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error)
	getRunFunc             func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error)
	getRunResultsFunc      func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error)
	registerHeartbeatFunc  func(ctx context.Context, nodeID string, req controllerapi.HeartbeatUpdate, sourceIP string) error
	updateNodeStatusFunc   func(ctx context.Context, nodeID string, req controllerapi.StatusUpdate) error
	startRunFunc           func(ctx context.Context, runID string) (controllerapi.StartRunResponse, error)
}

func (s stubHandlerLoadConfigurationService) LoadConfiguration(
	ctx context.Context,
	req controllerapi.LoadConfigurationRequest,
	requestedBy string,
) (controllerapi.LoadConfigurationResponse, string, error) {
	return s.loadConfigurationFunc(ctx, req, requestedBy)
}

func (s stubHandlerLoadConfigurationService) ListRuns(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
	if s.listRunsFunc == nil {
		return controllerapi.ListRunsResponse{}, nil
	}
	return s.listRunsFunc(ctx, limit)
}

func (s stubHandlerLoadConfigurationService) GetRun(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
	if s.getRunFunc == nil {
		return controllerapi.RunDetailsResponse{}, nil
	}
	return s.getRunFunc(ctx, runID)
}

func (s stubHandlerLoadConfigurationService) GetRunResults(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
	if s.getRunResultsFunc == nil {
		return controllerapi.RunResultsResponse{}, nil
	}
	return s.getRunResultsFunc(ctx, runID)
}

func (s stubHandlerLoadConfigurationService) RegisterNodeHeartbeat(ctx context.Context, nodeID string, req controllerapi.HeartbeatUpdate, sourceIP string) error {
	if s.registerHeartbeatFunc == nil {
		return nil
	}
	return s.registerHeartbeatFunc(ctx, nodeID, req, sourceIP)
}

func (s stubHandlerLoadConfigurationService) UpdateNodeStatus(ctx context.Context, nodeID string, req controllerapi.StatusUpdate) error {
	if s.updateNodeStatusFunc == nil {
		return nil
	}
	return s.updateNodeStatusFunc(ctx, nodeID, req)
}

func (s stubHandlerLoadConfigurationService) StartRun(ctx context.Context, runID string) (controllerapi.StartRunResponse, error) {
	if s.startRunFunc == nil {
		return controllerapi.StartRunResponse{}, nil
	}
	return s.startRunFunc(ctx, runID)
}

func TestHandlerLoadConfigurationSuccess(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			if requestedBy != "alice" {
				t.Fatalf("unexpected requestedBy %q", requestedBy)
			}
			if len(req.Tasks) != 1 {
				t.Fatalf("unexpected task count %d", len(req.Tasks))
			}
			return controllerapi.LoadConfigurationResponse{Tasks: []string{"task-1"}}, "run-1", nil
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/load-configuration", strings.NewReader(`{"tasks":[{"name":"task","description":"desc","url":"https://example.com","methods":[{"method":"GET","body":{},"headers":[],"loadProfile":{"profileType":"uniform","targetRps":1,"durationSeconds":1}}]}]}`))
	request.Header.Set("X-Actor", "alice")
	recorder := httptest.NewRecorder()

	actor := controllerapi.ActorHeader("alice")
	handler.LoadConfiguration(recorder, request, controllerapi.LoadConfigurationParams{XActor: &actor})

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if got := recorder.Header().Get("X-Run-Id"); got != "run-1" {
		t.Fatalf("X-Run-Id = %q, want %q", got, "run-1")
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"tasks":["task-1"]`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestHandlerLoadConfigurationInvalidJSON(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			t.Fatal("service should not be called")
			return controllerapi.LoadConfigurationResponse{}, "", nil
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/load-configuration", strings.NewReader(`{"tasks":`))
	recorder := httptest.NewRecorder()

	handler.LoadConfiguration(recorder, request, controllerapi.LoadConfigurationParams{})

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"code":"invalid_request"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestHandlerLoadConfigurationValidationError(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			return controllerapi.LoadConfigurationResponse{}, "", service.ValidationError{Message: "tasks must contain at least one task"}
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/load-configuration", strings.NewReader(`{"tasks":[]}`))
	recorder := httptest.NewRecorder()

	handler.LoadConfiguration(recorder, request, controllerapi.LoadConfigurationParams{})

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusBadRequest)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"code":"validation_error"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestHandlerLoadConfigurationInternalError(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			return controllerapi.LoadConfigurationResponse{}, "", errors.New("database unavailable")
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/load-configuration", strings.NewReader(`{"tasks":[]}`))
	recorder := httptest.NewRecorder()

	handler.LoadConfiguration(recorder, request, controllerapi.LoadConfigurationParams{})

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"code":"internal_error"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestHandlerRegisterNodeHeartbeat(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		registerHeartbeatFunc: func(ctx context.Context, nodeID string, req controllerapi.HeartbeatUpdate, sourceIP string) error {
			if nodeID != "node-1" {
				t.Fatalf("unexpected nodeID %q", nodeID)
			}
			if req.Status != "ready" {
				t.Fatalf("unexpected status %q", req.Status)
			}
			if sourceIP != "127.0.0.1" {
				t.Fatalf("unexpected sourceIP %q", sourceIP)
			}
			return nil
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/nodes/node-1/heartbeat", strings.NewReader(`{"status":"ready","timestamp":"2026-03-30T12:00:00Z"}`))
	request.RemoteAddr = "127.0.0.1:12345"
	recorder := httptest.NewRecorder()

	handler.RegisterNodeHeartbeat(recorder, request, "node-1")

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"acknowledged":true`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestHandlerUpdateNodeStatusConflict(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		updateNodeStatusFunc: func(ctx context.Context, nodeID string, req controllerapi.StatusUpdate) error {
			return service.ConflictError{Message: "not all nodes are ready"}
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/nodes/node-1/status", strings.NewReader(`{"runId":"run-1","status":"ready","timestamp":"2026-03-30T12:00:00Z"}`))
	recorder := httptest.NewRecorder()

	handler.UpdateNodeStatus(recorder, request, "node-1")

	if recorder.Code != http.StatusConflict {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusConflict)
	}
}

func TestHandlerStartRunSuccess(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		startRunFunc: func(ctx context.Context, runID string) (controllerapi.StartRunResponse, error) {
			if runID != "run-1" {
				t.Fatalf("unexpected runID %q", runID)
			}
			return controllerapi.StartRunResponse{Status: controllerapi.Starting}, nil
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/runs/run-1/start", nil)
	recorder := httptest.NewRecorder()

	handler.StartRun(recorder, request, "run-1")

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"status":"starting"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

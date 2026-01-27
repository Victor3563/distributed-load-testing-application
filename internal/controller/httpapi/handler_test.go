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
	loadConfigurationFunc func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error)
	listRunsFunc          func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error)
	getRunFunc            func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error)
	getRunResultsFunc     func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error)
}

func (s stubHandlerLoadConfigurationService) LoadConfiguration(
	ctx context.Context,
	req controllerapi.LoadConfigurationRequest,
	requestedBy string,
) (controllerapi.LoadConfigurationResponse, string, error) {
	return s.loadConfigurationFunc(ctx, req, requestedBy)
}

func (s stubHandlerLoadConfigurationService) ListRuns(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
	return s.listRunsFunc(ctx, limit)
}

func (s stubHandlerLoadConfigurationService) GetRun(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
	return s.getRunFunc(ctx, runID)
}

func (s stubHandlerLoadConfigurationService) GetRunResults(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
	return s.getRunResultsFunc(ctx, runID)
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
			return controllerapi.LoadConfigurationResponse{RunId: "run-1", Tasks: []string{"task-1"}}, "run-1", nil
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/load-configuration", strings.NewReader(`{"tasks":[{"name":"task","description":"desc","url":"https://example.com","methods":[{"method":"GET","body":{},"headers":[],"loadProfile":{"profileType":"uniform","targetRps":1,"durationSeconds":1}}]}]}`))
	request.Header.Set("X-Actor", "alice")
	recorder := httptest.NewRecorder()

	handler.LoadConfiguration(recorder, request, controllerapi.LoadConfigurationParams{
		XActor: ptrActorHeader("alice"),
	})

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if got := recorder.Header().Get("X-Run-Id"); got != "run-1" {
		t.Fatalf("X-Run-Id = %q, want %q", got, "run-1")
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"tasks":["task-1"]`) {
		t.Fatalf("unexpected body %q", body)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"runId":"run-1"`) {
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

func TestHandlerListRunsSuccess(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			return controllerapi.LoadConfigurationResponse{}, "", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			if limit != 10 {
				t.Fatalf("limit = %d, want 10", limit)
			}
			return controllerapi.ListRunsResponse{
				Limit: 10,
				Runs: []controllerapi.RunSummary{
					{Id: "run-1", Status: controllerapi.RunStatusValidated, ConfigurationHash: "hash", TaskCount: 1},
				},
			}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			return controllerapi.RunDetailsResponse{}, nil
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			return controllerapi.RunResultsResponse{}, nil
		},
	})

	request := httptest.NewRequest(http.MethodGet, "/api/v1/controller/runs?limit=10", nil)
	recorder := httptest.NewRecorder()

	limit := controllerapi.LimitQuery(10)
	handler.ListRuns(recorder, request, controllerapi.ListRunsParams{Limit: &limit})

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"id":"run-1"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestHandlerGetRunNotFound(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			return controllerapi.LoadConfigurationResponse{}, "", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			return controllerapi.ListRunsResponse{}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			return controllerapi.RunDetailsResponse{}, service.NotFoundError{Message: "run not found"}
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			return controllerapi.RunResultsResponse{}, nil
		},
	})

	request := httptest.NewRequest(http.MethodGet, "/api/v1/controller/runs/run-404", nil)
	recorder := httptest.NewRecorder()

	handler.GetRun(recorder, request, "run-404")

	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNotFound)
	}
}

func TestHandlerGetRunResultsSuccess(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			return controllerapi.LoadConfigurationResponse{}, "", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			return controllerapi.ListRunsResponse{}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			return controllerapi.RunDetailsResponse{}, nil
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			return controllerapi.RunResultsResponse{
				RunId:           runID,
				Status:          controllerapi.RunStatusFinished,
				ResultAvailable: true,
				Summary:         controllerapi.JsonObject{"rps": float64(10)},
				Artifacts:       controllerapi.JsonObject{},
				NodeResults:     []controllerapi.NodeRunResult{},
			}, nil
		},
	})

	request := httptest.NewRequest(http.MethodGet, "/api/v1/controller/runs/run-1/results", nil)
	recorder := httptest.NewRecorder()

	handler.GetRunResults(recorder, request, "run-1")

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"resultAvailable":true`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func ptrActorHeader(v string) *controllerapi.ActorHeader {
	value := controllerapi.ActorHeader(v)
	return &value
}

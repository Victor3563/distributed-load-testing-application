package httpapi

import (
	"context"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
)

func TestRouterLoadConfigurationEndToEnd(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			if requestedBy != "alice" {
				t.Fatalf("requestedBy = %q, want %q", requestedBy, "alice")
			}
			if len(req.Tasks) != 1 {
				t.Fatalf("len(req.Tasks) = %d, want 1", len(req.Tasks))
			}
			return controllerapi.LoadConfigurationResponse{
				RunId: "run-1",
				Tasks: []string{"task-1"},
			}, "run-1", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			return controllerapi.ListRunsResponse{}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			return controllerapi.RunDetailsResponse{}, nil
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			return controllerapi.RunResultsResponse{}, nil
		},
	})

	router := controllerapi.HandlerWithOptions(handler, controllerapi.StdHTTPServerOptions{
		BaseRouter: http.NewServeMux(),
		Middlewares: []controllerapi.MiddlewareFunc{
			LoggingMiddleware(log.New(io.Discard, "", 0)),
			APIKeyMiddleware("secret"),
		},
	})

	request := httptest.NewRequest(http.MethodPost, "/api/v1/controller/load-configuration", strings.NewReader(`{"tasks":[{"name":"task","description":"desc","url":"https://example.com","methods":[{"method":"GET","body":{},"headers":[],"loadProfile":{"profileType":"uniform","targetRps":1,"durationSeconds":1}}]}]}`))
	request.Header.Set("X-API-Key", "secret")
	request.Header.Set("X-Actor", "alice")
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if got := recorder.Header().Get("X-Run-Id"); got != "run-1" {
		t.Fatalf("X-Run-Id = %q, want %q", got, "run-1")
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"runId":"run-1"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

func TestRouterRejectsMissingAPIKey(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			t.Fatal("service should not be called")
			return controllerapi.LoadConfigurationResponse{}, "", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			t.Fatal("service should not be called")
			return controllerapi.ListRunsResponse{}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			t.Fatal("service should not be called")
			return controllerapi.RunDetailsResponse{}, nil
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			t.Fatal("service should not be called")
			return controllerapi.RunResultsResponse{}, nil
		},
	})

	router := controllerapi.HandlerWithOptions(handler, controllerapi.StdHTTPServerOptions{
		BaseRouter: http.NewServeMux(),
		Middlewares: []controllerapi.MiddlewareFunc{
			APIKeyMiddleware("secret"),
		},
	})

	request := httptest.NewRequest(http.MethodGet, "/api/v1/controller/runs", nil)
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
}

func TestRouterListRunsParsesLimit(t *testing.T) {
	t.Parallel()

	handler := NewHandler(stubHandlerLoadConfigurationService{
		loadConfigurationFunc: func(ctx context.Context, req controllerapi.LoadConfigurationRequest, requestedBy string) (controllerapi.LoadConfigurationResponse, string, error) {
			return controllerapi.LoadConfigurationResponse{}, "", nil
		},
		listRunsFunc: func(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
			if limit != 7 {
				t.Fatalf("limit = %d, want 7", limit)
			}
			return controllerapi.ListRunsResponse{Limit: 7}, nil
		},
		getRunFunc: func(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
			return controllerapi.RunDetailsResponse{}, nil
		},
		getRunResultsFunc: func(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
			return controllerapi.RunResultsResponse{}, nil
		},
	})

	router := controllerapi.Handler(handler)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/controller/runs?limit=7", nil)
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
}

func TestRouterGetRunResultsParsesPath(t *testing.T) {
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
			if runID != "run-42" {
				t.Fatalf("runID = %q, want %q", runID, "run-42")
			}
			return controllerapi.RunResultsResponse{
				RunId:           runID,
				Status:          controllerapi.RunStatusValidated,
				ResultAvailable: false,
				Summary:         controllerapi.JsonObject{},
				Artifacts:       controllerapi.JsonObject{},
				NodeResults:     []controllerapi.NodeRunResult{},
			}, nil
		},
	})

	router := controllerapi.Handler(handler)
	request := httptest.NewRequest(http.MethodGet, "/api/v1/controller/runs/run-42/results", nil)
	recorder := httptest.NewRecorder()

	router.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"runId":"run-42"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

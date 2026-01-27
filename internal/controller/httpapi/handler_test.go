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
}

func (s stubHandlerLoadConfigurationService) LoadConfiguration(
	ctx context.Context,
	req controllerapi.LoadConfigurationRequest,
	requestedBy string,
) (controllerapi.LoadConfigurationResponse, string, error) {
	return s.loadConfigurationFunc(ctx, req, requestedBy)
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

	handler.LoadConfiguration(recorder, request)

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

	handler.LoadConfiguration(recorder, request)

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

	handler.LoadConfiguration(recorder, request)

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

	handler.LoadConfiguration(recorder, request)

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusInternalServerError)
	}
	if body := recorder.Body.String(); !strings.Contains(body, `"code":"internal_error"`) {
		t.Fatalf("unexpected body %q", body)
	}
}

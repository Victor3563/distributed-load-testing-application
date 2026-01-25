package httpapi

import (
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
)

func TestAPIKeyMiddlewareRejectsInvalidKey(t *testing.T) {
	t.Parallel()

	middleware := APIKeyMiddleware("secret")
	nextCalled := false
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nextCalled = true
		w.WriteHeader(http.StatusOK)
	}))

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
	if nextCalled {
		t.Fatal("next handler should not be called")
	}
}

func TestAPIKeyMiddlewareAllowsValidKey(t *testing.T) {
	t.Parallel()

	middleware := APIKeyMiddleware("secret")
	handler := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.Header.Set("X-API-Key", "secret")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusNoContent)
	}
}

func TestLoggingMiddlewarePassesRequest(t *testing.T) {
	t.Parallel()

	middleware := LoggingMiddleware(log.New(io.Discard, "", 0))
	wrapped := middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
	}))

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	recorder := httptest.NewRecorder()
	wrapped.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusAccepted)
	}
}

var _ controllerapi.MiddlewareFunc = APIKeyMiddleware("")

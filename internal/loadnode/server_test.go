package loadnode

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestServerRequiresAPIKeyWhenConfigured(t *testing.T) {
	t.Parallel()

	sm := NewStateMachine()
	node := NewNode(NodeConfig{
		NodeID:       "node-1",
		BaseCtx:      context.Background(),
		StateMachine: sm,
		Generator:    NewGenerator(GeneratorConfig{}),
	})
	server := NewServer(node, ":0", "secret")

	request := httptest.NewRequest(http.MethodGet, "/api/v1/node/status", nil)
	recorder := httptest.NewRecorder()

	server.httpServer.Handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusUnauthorized)
	}
}

func TestServerAllowsStatusWithValidAPIKey(t *testing.T) {
	t.Parallel()

	sm := NewStateMachine()
	node := NewNode(NodeConfig{
		NodeID:       "node-1",
		BaseCtx:      context.Background(),
		StateMachine: sm,
		Generator:    NewGenerator(GeneratorConfig{}),
	})
	server := NewServer(node, ":0", "secret")

	request := httptest.NewRequest(http.MethodGet, "/api/v1/node/status", nil)
	request.Header.Set("X-API-Key", "secret")
	recorder := httptest.NewRecorder()

	server.httpServer.Handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}
}

func TestServerExposesPrometheusMetricsWithoutAPIKey(t *testing.T) {
	t.Parallel()

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
	}))
	defer target.Close()

	body := json.RawMessage(`{}`)
	targetRPS := 2.0
	durationSeconds := 1.0

	plan, err := BuildPreparedPlan(Assignment{
		RunID: "run-1",
		Configuration: LoadConfiguration{
			Tasks: []Task{
				{
					Name:        "login",
					Description: "login flow",
					URL:         target.URL + "/login",
					Methods: []Method{
						{
							Method: "POST",
							Body:   body,
							Headers: []Header{
								{Name: "Content-Type", Value: "application/json"},
							},
							LoadProfile: LoadProfile{
								ProfileType:     "uniform",
								TargetRPS:       &targetRPS,
								DurationSeconds: &durationSeconds,
							},
						},
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildPreparedPlan() error = %v", err)
	}

	sm := NewStateMachine()
	gen := NewGenerator(GeneratorConfig{Concurrency: 1})
	node := NewNode(NodeConfig{
		NodeID:       "node-1",
		BaseCtx:      context.Background(),
		StateMachine: sm,
		Generator:    gen,
	})
	server := NewServer(node, ":0", "secret")

	if err := gen.Run(context.Background(), plan); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	request := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recorder := httptest.NewRecorder()

	server.httpServer.Handler.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", recorder.Code, http.StatusOK)
	}

	bodyText := recorder.Body.String()
	if !strings.Contains(bodyText, "loadtest_requests_total{") ||
		!strings.Contains(bodyText, "run_id=\"run-1\"") ||
		!strings.Contains(bodyText, "node_id=\"node-1\"") ||
		!strings.Contains(bodyText, "task=\"login\"") ||
		!strings.Contains(bodyText, "method=\"POST\"") ||
		!strings.Contains(bodyText, "status_code=\"201\"") ||
		!strings.Contains(bodyText, "url=\""+target.URL+"/login\"") {
		t.Fatalf("metrics output does not contain request counter:\n%s", bodyText)
	}
	if !strings.Contains(bodyText, "loadtest_request_duration_seconds_bucket{") {
		t.Fatalf("metrics output does not contain request duration histogram:\n%s", bodyText)
	}
}

func TestServerProtectsNodeAPIButNotMetricsEndpoint(t *testing.T) {
	t.Parallel()

	sm := NewStateMachine()
	node := NewNode(NodeConfig{
		NodeID:       "node-1",
		BaseCtx:      context.Background(),
		StateMachine: sm,
		Generator:    NewGenerator(GeneratorConfig{}),
	})
	server := NewServer(node, ":0", "secret")

	apiRequest := httptest.NewRequest(http.MethodGet, "/api/v1/node/status", nil)
	apiRecorder := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(apiRecorder, apiRequest)

	if apiRecorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want %d", apiRecorder.Code, http.StatusUnauthorized)
	}

	metricsRequest := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	metricsRecorder := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(metricsRecorder, metricsRequest)

	if metricsRecorder.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want %d", metricsRecorder.Code, http.StatusOK)
	}

	if contentType := metricsRecorder.Header().Get("Content-Type"); !strings.Contains(contentType, "text/plain") {
		t.Fatalf("content-type = %q, want text/plain", contentType)
	}
}

func TestHTTPControllerClientSendsStatusAndHeartbeatWithAPIKey(t *testing.T) {
	t.Parallel()

	var statusCalled bool
	var heartbeatCalled bool

	controller := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "controller-secret" {
			t.Fatalf("unexpected api key %q", r.Header.Get("X-API-Key"))
		}

		switch r.URL.Path {
		case "/api/v1/controller/nodes/node-1/status":
			statusCalled = true
			w.WriteHeader(http.StatusOK)
		case "/api/v1/controller/nodes/node-1/heartbeat":
			heartbeatCalled = true
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
	}))
	defer controller.Close()

	client := NewHTTPControllerClient(controller.URL, "controller-secret")
	if err := client.NotifyStatus(context.Background(), "node-1", "run-1", StateRunning, ""); err != nil {
		t.Fatalf("NotifyStatus() error = %v", err)
	}
	if err := client.NotifyHeartbeat(context.Background(), "node-1", HeartbeatPayload{
		DisplayName:    "Node 1",
		AdvertisedAddr: "127.0.0.1:8081",
		Status:         StateReady,
		RunID:          "run-1",
		Timestamp:      time.Now().UTC(),
	}); err != nil {
		t.Fatalf("NotifyHeartbeat() error = %v", err)
	}

	if !statusCalled {
		t.Fatal("status callback was not sent")
	}
	if !heartbeatCalled {
		t.Fatal("heartbeat callback was not sent")
	}
}

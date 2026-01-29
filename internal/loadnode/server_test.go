package loadnode

import (
	"context"
	"net/http"
	"net/http/httptest"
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

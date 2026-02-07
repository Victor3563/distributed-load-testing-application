package nodeclient

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientGetStatusAndMetricsAndStartRun(t *testing.T) {
	t.Parallel()

	var seenAPIKey string
	var startedRunID string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenAPIKey = r.Header.Get("X-API-Key")

		switch r.URL.Path {
		case "/api/v1/node/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":     "ready",
				"runId":     "run-1",
				"lastError": "",
			})
		case "/api/v1/node/start":
			var payload map[string]string
			_ = json.NewDecoder(r.Body).Decode(&payload)
			startedRunID = payload["runId"]
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": "running",
			})
		case "/api/v1/node/metrics":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalRequests": int64(120),
				"totalErrors":   int64(3),
				"statusCodes": map[string]int64{
					"200": 117,
					"500": 3,
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	client := New(Config{APIKey: "node-secret"})

	status, err := client.GetStatus(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("GetStatus() error = %v", err)
	}
	if status.State != "ready" || status.RunID != "run-1" {
		t.Fatalf("unexpected status payload: %#v", status)
	}

	if err := client.StartRun(context.Background(), server.URL, "run-1"); err != nil {
		t.Fatalf("StartRun() error = %v", err)
	}
	if startedRunID != "run-1" {
		t.Fatalf("started run id = %q, want %q", startedRunID, "run-1")
	}

	metrics, err := client.GetMetrics(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("GetMetrics() error = %v", err)
	}
	if metrics.TotalRequests != 120 || metrics.TotalErrors != 3 {
		t.Fatalf("unexpected metrics payload: %#v", metrics)
	}
	if metrics.StatusCodes[200] != 117 || metrics.StatusCodes[500] != 3 {
		t.Fatalf("unexpected parsed status codes: %#v", metrics.StatusCodes)
	}
	if seenAPIKey != "node-secret" {
		t.Fatalf("X-API-Key = %q, want %q", seenAPIKey, "node-secret")
	}
}

func TestClientSkipsInvalidMetricStatusCodeKeys(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"totalRequests": int64(5),
			"totalErrors":   int64(0),
			"statusCodes": map[string]int64{
				"200": 4,
				"bad": 1,
			},
		})
	}))
	defer server.Close()

	client := New(Config{})
	metrics, err := client.GetMetrics(context.Background(), server.URL)
	if err != nil {
		t.Fatalf("GetMetrics() error = %v", err)
	}

	if len(metrics.StatusCodes) != 1 || metrics.StatusCodes[200] != 4 {
		t.Fatalf("unexpected parsed status codes: %#v", metrics.StatusCodes)
	}
}

func TestBuildNodeURLNormalizesHostPort(t *testing.T) {
	t.Parallel()

	got, err := buildNodeURL("127.0.0.1:8081", "/api/v1/node/status")
	if err != nil {
		t.Fatalf("buildNodeURL() error = %v", err)
	}
	if got != "http://127.0.0.1:8081/api/v1/node/status" {
		t.Fatalf("buildNodeURL() = %q", got)
	}
}

package cli

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestClientSubmitLoadConfiguration(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/controller/load-configuration" {
			t.Fatalf("path = %q, want %q", r.URL.Path, "/api/v1/controller/load-configuration")
		}
		if r.Method != http.MethodPost {
			t.Fatalf("method = %q, want %q", r.Method, http.MethodPost)
		}
		if got := r.Header.Get("X-API-Key"); got != "secret" {
			t.Fatalf("X-API-Key = %q, want %q", got, "secret")
		}
		if got := r.Header.Get("X-Actor"); got != "victor" {
			t.Fatalf("X-Actor = %q, want %q", got, "victor")
		}

		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Fatalf("decode request body: %v", err)
		}
		if _, ok := body["tasks"]; !ok {
			t.Fatalf("request body does not contain tasks: %#v", body)
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Run-Id", "run-123")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"runId": "run-123",
			"tasks": []string{"task-1"},
		})
	}))
	defer server.Close()

	cfg := LoadConfiguration{
		Tasks: []Task{
			{
				Name:        "task",
				Description: "desc",
				URL:         "https://example.com",
				Methods: []Method{
					{
						Method:  "GET",
						Body:    map[string]any{},
						Headers: []Header{},
						LoadProfile: LoadProfile{
							ProfileType:     "uniform",
							TargetRPS:       ptrFloat64(1),
							DurationSeconds: ptrFloat64(5),
						},
					},
				},
			},
		},
	}

	client := Client{
		BaseURL:    server.URL,
		APIKey:     "secret",
		Actor:      "victor",
		HTTPClient: server.Client(),
	}

	result, err := client.SubmitLoadConfiguration(context.Background(), cfg)
	if err != nil {
		t.Fatalf("SubmitLoadConfiguration() error = %v", err)
	}

	if result.RunID != "run-123" {
		t.Fatalf("result.RunID = %q, want %q", result.RunID, "run-123")
	}
	if len(result.TaskIDs) != 1 || result.TaskIDs[0] != "task-1" {
		t.Fatalf("result.TaskIDs = %#v, want []string{\"task-1\"}", result.TaskIDs)
	}
}

func TestClientSubmitLoadConfigurationReturnsControllerError(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"code":    "validation_error",
			"message": "tasks must contain at least one task",
		})
	}))
	defer server.Close()

	client := Client{
		BaseURL:    server.URL,
		HTTPClient: server.Client(),
	}

	_, err := client.SubmitLoadConfiguration(context.Background(), LoadConfiguration{
		Tasks: []Task{
			{
				Name:        "task",
				Description: "desc",
				URL:         "https://example.com",
				Methods: []Method{
					{
						Method:  "GET",
						Body:    map[string]any{},
						Headers: []Header{},
						LoadProfile: LoadProfile{
							ProfileType:     "uniform",
							TargetRPS:       ptrFloat64(1),
							DurationSeconds: ptrFloat64(1),
						},
					},
				},
			},
		},
	})
	if err == nil {
		t.Fatal("expected controller error, got nil")
	}
}

func TestClientListRuns(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/controller/runs" {
			t.Fatalf("path = %q, want %q", r.URL.Path, "/api/v1/controller/runs")
		}
		if got := r.URL.Query().Get("limit"); got != "10" {
			t.Fatalf("limit = %q, want %q", got, "10")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"limit": 10,
			"runs": []map[string]any{
				{
					"id":                "run-1",
					"status":            "validated",
					"configurationHash": "hash-1",
					"taskCount":         1,
					"createdAt":         "2026-03-28T10:00:00Z",
				},
			},
		})
	}))
	defer server.Close()

	client := Client{BaseURL: server.URL, HTTPClient: server.Client()}
	response, err := client.ListRuns(context.Background(), 10)
	if err != nil {
		t.Fatalf("ListRuns() error = %v", err)
	}
	if response.Limit != 10 {
		t.Fatalf("response.Limit = %d, want 10", response.Limit)
	}
	if len(response.Runs) != 1 || response.Runs[0].Id != "run-1" {
		t.Fatalf("unexpected response: %#v", response)
	}
}

func TestClientGetRunResults(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/controller/runs/run-1/results" {
			t.Fatalf("path = %q, want %q", r.URL.Path, "/api/v1/controller/runs/run-1/results")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"runId":           "run-1",
			"status":          "finished",
			"resultAvailable": true,
			"finalStatus":     "finished",
			"summary":         map[string]any{"rps": 10},
			"artifacts":       map[string]any{},
			"nodeResults": []map[string]any{
				{
					"nodeKey":    "node-1",
					"finalState": "finished",
					"summary":    map[string]any{},
					"artifacts":  map[string]any{},
				},
			},
		})
	}))
	defer server.Close()

	client := Client{BaseURL: server.URL, HTTPClient: server.Client()}
	response, err := client.GetRunResults(context.Background(), "run-1")
	if err != nil {
		t.Fatalf("GetRunResults() error = %v", err)
	}
	if response.RunId != "run-1" {
		t.Fatalf("response.RunId = %q, want %q", response.RunId, "run-1")
	}
	if len(response.NodeResults) != 1 || response.NodeResults[0].NodeKey != "node-1" {
		t.Fatalf("unexpected response: %#v", response)
	}
}

func TestClientGetRun(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/controller/runs/run-1" {
			t.Fatalf("path = %q, want %q", r.URL.Path, "/api/v1/controller/runs/run-1")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":                   "run-1",
			"status":               "validated",
			"configurationVersion": "v1",
			"taskCount":            1,
			"expectedNodeCount":    0,
			"selectedNodeCount":    0,
			"metadata":             map[string]any{},
			"resultSummary":        map[string]any{},
			"configuration": map[string]any{
				"tasks": []map[string]any{},
			},
			"createdAt": "2026-03-28T10:00:00Z",
		})
	}))
	defer server.Close()

	client := Client{BaseURL: server.URL, HTTPClient: server.Client()}
	response, err := client.GetRun(context.Background(), "run-1")
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if response.Id != "run-1" {
		t.Fatalf("response.Id = %q, want %q", response.Id, "run-1")
	}
}

func TestClientGetRunRequiresRunID(t *testing.T) {
	t.Parallel()

	client := Client{}
	_, err := client.GetRun(context.Background(), "")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
}

func ptrFloat64(v float64) *float64 {
	return &v
}

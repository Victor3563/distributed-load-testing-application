package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestRunRunsListJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"limit": 5,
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

	output := captureStdout(t, func() {
		err := run([]string{"runs", "list", "--controller-url", server.URL, "--limit", "5", "--output", "json"})
		if err != nil {
			t.Fatalf("run() error = %v", err)
		}
	})

	if !strings.Contains(output, `"id":"run-1"`) {
		t.Fatalf("unexpected output %q", output)
	}
}

func TestRunRunsResultsText(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"runId":           "run-1",
			"status":          "finished",
			"resultAvailable": true,
			"finalStatus":     "finished",
			"totalRequests":   100,
			"summary":         map[string]any{},
			"artifacts":       map[string]any{},
			"nodeResults":     []map[string]any{},
		})
	}))
	defer server.Close()

	output := captureStdout(t, func() {
		err := run([]string{"runs", "results", "--controller-url", server.URL, "--run-id", "run-1"})
		if err != nil {
			t.Fatalf("run() error = %v", err)
		}
	})

	if !strings.Contains(output, "run id: run-1") {
		t.Fatalf("unexpected output %q", output)
	}
	if !strings.Contains(output, "total requests: 100") {
		t.Fatalf("unexpected output %q", output)
	}
}

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()

	originalStdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe() error = %v", err)
	}
	os.Stdout = writer

	outputCh := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, reader)
		outputCh <- buf.String()
	}()

	fn()

	_ = writer.Close()
	os.Stdout = originalStdout

	return <-outputCh
}

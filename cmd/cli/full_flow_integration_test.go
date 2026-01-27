//go:build integration

package main

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/httpapi"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/service"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestFullUserCLIControllerFlowIntegration(t *testing.T) {
	repo := newCLIIntegrationRepository(t)
	server := newCLIIntegrationServer(t, repo)
	defer server.Close()

	configPath := writeTempYAMLConfig(t)

	validateOutput := captureStdout(t, func() {
		err := run([]string{"validate", "--file", configPath, "--output", "json"})
		if err != nil {
			t.Fatalf("validate error = %v", err)
		}
	})
	if !containsJSONField(validateOutput, `"valid":true`) {
		t.Fatalf("unexpected validate output %q", validateOutput)
	}

	runOutput := captureStdout(t, func() {
		err := run([]string{
			"run",
			"--file", configPath,
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--actor", "integration-user",
			"--output", "json",
		})
		if err != nil {
			t.Fatalf("run error = %v", err)
		}
	})

	var runResponse struct {
		RunID string `json:"runId"`
	}
	if err := json.Unmarshal([]byte(runOutput), &runResponse); err != nil {
		t.Fatalf("decode run output: %v", err)
	}
	if runResponse.RunID == "" {
		t.Fatal("run response missing runId")
	}

	listOutput := captureStdout(t, func() {
		err := run([]string{
			"runs", "list",
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--output", "json",
		})
		if err != nil {
			t.Fatalf("runs list error = %v", err)
		}
	})

	var listResponse struct {
		Runs []struct {
			ID string `json:"id"`
		} `json:"runs"`
	}
	if err := json.Unmarshal([]byte(listOutput), &listResponse); err != nil {
		t.Fatalf("decode list output: %v", err)
	}
	if len(listResponse.Runs) == 0 || listResponse.Runs[0].ID != runResponse.RunID {
		t.Fatalf("unexpected list output %q", listOutput)
	}

	getOutput := captureStdout(t, func() {
		err := run([]string{
			"runs", "get",
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--run-id", runResponse.RunID,
			"--output", "json",
		})
		if err != nil {
			t.Fatalf("runs get error = %v", err)
		}
	})

	var getResponse struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal([]byte(getOutput), &getResponse); err != nil {
		t.Fatalf("decode get output: %v", err)
	}
	if getResponse.ID != runResponse.RunID {
		t.Fatalf("get response id = %q, want %q", getResponse.ID, runResponse.RunID)
	}

	totalRequests := int64(111)
	successfulRequests := int64(108)
	failedRequests := int64(3)
	completedAt := time.Now().UTC().Truncate(time.Second)
	if err := repo.SaveRunResult(context.Background(), postgres.RunResultInput{
		RunID:              runResponse.RunID,
		FinalStatus:        "finished",
		TotalRequests:      &totalRequests,
		SuccessfulRequests: &successfulRequests,
		FailedRequests:     &failedRequests,
		Summary:            map[string]any{"rps": 22},
		Artifacts:          map[string]any{"report": "inline"},
		CompletedAt:        &completedAt,
	}); err != nil {
		t.Fatalf("SaveRunResult() error = %v", err)
	}

	resultsOutput := captureStdout(t, func() {
		err := run([]string{
			"runs", "results",
			"--controller-url", server.URL,
			"--api-key", "secret",
			"--run-id", runResponse.RunID,
			"--output", "json",
		})
		if err != nil {
			t.Fatalf("runs results error = %v", err)
		}
	})

	var resultsResponse struct {
		RunID           string `json:"runId"`
		ResultAvailable bool   `json:"resultAvailable"`
		FinalStatus     string `json:"finalStatus"`
	}
	if err := json.Unmarshal([]byte(resultsOutput), &resultsResponse); err != nil {
		t.Fatalf("decode results output: %v", err)
	}
	if resultsResponse.RunID != runResponse.RunID {
		t.Fatalf("results runId = %q, want %q", resultsResponse.RunID, runResponse.RunID)
	}
	if !resultsResponse.ResultAvailable {
		t.Fatal("results response should have resultAvailable=true")
	}
	if resultsResponse.FinalStatus != "finished" {
		t.Fatalf("finalStatus = %q, want %q", resultsResponse.FinalStatus, "finished")
	}
}

func newCLIIntegrationServer(t *testing.T, repo *postgres.Repository) *httptest.Server {
	t.Helper()

	handler := httpapi.NewHandler(service.NewLoadConfigurationService(repo))
	router := controllerapi.HandlerWithOptions(handler, controllerapi.StdHTTPServerOptions{
		BaseRouter: http.NewServeMux(),
		Middlewares: []controllerapi.MiddlewareFunc{
			httpapi.LoggingMiddleware(log.New(io.Discard, "", 0)),
			httpapi.APIKeyMiddleware("secret"),
		},
	})

	return httptest.NewServer(router)
}

func newCLIIntegrationRepository(t *testing.T) *postgres.Repository {
	t.Helper()

	ctx := context.Background()
	container, err := tcpostgres.Run(
		ctx,
		"postgres:17-alpine",
		tcpostgres.WithDatabase("controller"),
		tcpostgres.WithUsername("controller"),
		tcpostgres.WithPassword("controller"),
		tcpostgres.WithInitScripts(cliControllerMigrationPath(t)),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}

	t.Cleanup(func() {
		_ = container.Terminate(context.Background())
	})

	connectionString, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("postgres connection string: %v", err)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		repo, err := postgres.New(ctx, connectionString)
		if err == nil {
			t.Cleanup(repo.Close)
			return repo
		}
		if time.Now().After(deadline) {
			t.Fatalf("create repository: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func cliControllerMigrationPath(t *testing.T) string {
	t.Helper()

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}

	path := filepath.Join(wd, "..", "..", "db", "migrations", "controller", "000001_controller_schema.up.sql")
	absPath, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs migration path: %v", err)
	}
	if _, err := os.Stat(absPath); err != nil {
		t.Fatalf("stat migration path %q: %v", absPath, err)
	}
	return absPath
}

func containsJSONField(output, expected string) bool {
	return strings.Contains(output, expected)
}

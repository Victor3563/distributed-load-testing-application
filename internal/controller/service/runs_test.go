package service

import (
	"context"
	"errors"
	"testing"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
)

func TestListRunsSuccess(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		listRunsFunc: func(ctx context.Context, options postgres.ListRunsOptions) ([]postgres.RunSummary, error) {
			if options.Limit != 25 {
				t.Fatalf("options.Limit = %d, want 25", options.Limit)
			}
			return []postgres.RunSummary{
				{
					ID:                "run-1",
					Status:            "validated",
					ConfigurationHash: "hash-1",
					TaskCount:         2,
					CreatedAt:         now,
				},
			}, nil
		},
	})

	response, err := service.ListRuns(context.Background(), 25)
	if err != nil {
		t.Fatalf("ListRuns() error = %v", err)
	}

	if response.Limit != 25 {
		t.Fatalf("response.Limit = %d, want 25", response.Limit)
	}
	if len(response.Runs) != 1 || response.Runs[0].Id != "run-1" {
		t.Fatalf("unexpected runs: %#v", response.Runs)
	}
	if response.Runs[0].Status != controllerapi.RunStatusValidated {
		t.Fatalf("response.Runs[0].Status = %q, want %q", response.Runs[0].Status, controllerapi.RunStatusValidated)
	}
}

func TestGetRunSuccess(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		getRunDetailsFunc: func(ctx context.Context, runID string) (postgres.RunDetails, error) {
			if runID != "run-1" {
				t.Fatalf("runID = %q, want %q", runID, "run-1")
			}
			return postgres.RunDetails{
				ID:                   "run-1",
				Status:               "validated",
				ConfigurationVersion: "v1",
				TaskCount:            1,
				ExpectedNodeCount:    0,
				SelectedNodeCount:    0,
				Metadata:             controllerapi.JsonObject{"source": "http_api"},
				ResultSummary:        controllerapi.JsonObject{},
				Configuration:        validLoadConfigurationRequest(t),
				CreatedAt:            now,
			}, nil
		},
	})

	response, err := service.GetRun(context.Background(), "run-1")
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}

	if response.Id != "run-1" {
		t.Fatalf("response.Id = %q, want %q", response.Id, "run-1")
	}
	if response.Status != controllerapi.RunStatusValidated {
		t.Fatalf("response.Status = %q, want %q", response.Status, controllerapi.RunStatusValidated)
	}
	if len(response.Configuration.Tasks) != 1 {
		t.Fatalf("unexpected configuration: %#v", response.Configuration)
	}
}

func TestGetRunNotFound(t *testing.T) {
	t.Parallel()

	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		getRunDetailsFunc: func(ctx context.Context, runID string) (postgres.RunDetails, error) {
			return postgres.RunDetails{}, postgres.ErrRunNotFound
		},
	})

	_, err := service.GetRun(context.Background(), "missing")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var notFoundErr NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("expected NotFoundError, got %T", err)
	}
}

func TestGetRunResultsSuccessWithoutPersistedResult(t *testing.T) {
	t.Parallel()

	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		getRunResultsFunc: func(ctx context.Context, runID string) (postgres.RunResults, error) {
			return postgres.RunResults{
				RunID:           runID,
				Status:          "validated",
				ResultAvailable: false,
				Summary:         controllerapi.JsonObject{},
				Artifacts:       controllerapi.JsonObject{},
			}, nil
		},
	})

	response, err := service.GetRunResults(context.Background(), "run-1")
	if err != nil {
		t.Fatalf("GetRunResults() error = %v", err)
	}

	if response.RunId != "run-1" {
		t.Fatalf("response.RunId = %q, want %q", response.RunId, "run-1")
	}
	if response.ResultAvailable {
		t.Fatal("response.ResultAvailable = true, want false")
	}
	if response.Status != controllerapi.RunStatusValidated {
		t.Fatalf("response.Status = %q, want %q", response.Status, controllerapi.RunStatusValidated)
	}
}

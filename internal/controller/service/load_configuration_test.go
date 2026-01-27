package service

import (
	"context"
	"errors"
	"testing"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
)

type stubLoadConfigurationStore struct {
	createRunFunc     func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error)
	listRunsFunc      func(ctx context.Context, options postgres.ListRunsOptions) ([]postgres.RunSummary, error)
	getRunDetailsFunc func(ctx context.Context, runID string) (postgres.RunDetails, error)
	getRunResultsFunc func(ctx context.Context, runID string) (postgres.RunResults, error)
}

func (s stubLoadConfigurationStore) CreateRun(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
	return s.createRunFunc(ctx, input)
}

func (s stubLoadConfigurationStore) ListRuns(ctx context.Context, options postgres.ListRunsOptions) ([]postgres.RunSummary, error) {
	if s.listRunsFunc == nil {
		return nil, nil
	}
	return s.listRunsFunc(ctx, options)
}

func (s stubLoadConfigurationStore) GetRunDetails(ctx context.Context, runID string) (postgres.RunDetails, error) {
	if s.getRunDetailsFunc == nil {
		return postgres.RunDetails{}, nil
	}
	return s.getRunDetailsFunc(ctx, runID)
}

func (s stubLoadConfigurationStore) GetRunResults(ctx context.Context, runID string) (postgres.RunResults, error) {
	if s.getRunResultsFunc == nil {
		return postgres.RunResults{}, nil
	}
	return s.getRunResultsFunc(ctx, runID)
}

func TestLoadConfigurationSuccess(t *testing.T) {
	t.Parallel()

	request := validLoadConfigurationRequest(t)
	var storedRequest controllerapi.LoadConfigurationRequest
	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		createRunFunc: func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
			var ok bool
			storedRequest, ok = input.Request.(controllerapi.LoadConfigurationRequest)
			if !ok {
				t.Fatalf("unexpected request type %T", input.Request)
			}
			if input.RequestedBy != "tester" {
				t.Fatalf("unexpected requested_by: %q", input.RequestedBy)
			}

			return postgres.CreateRunResult{
				RunID:   "run-1",
				TaskIDs: []string{"task-1"},
			}, nil
		},
	})

	response, runID, err := service.LoadConfiguration(context.Background(), request, "tester")
	if err != nil {
		t.Fatalf("LoadConfiguration() error = %v", err)
	}

	if runID != "run-1" {
		t.Fatalf("unexpected runID %q", runID)
	}
	if len(response.Tasks) != 1 || response.Tasks[0] != "task-1" {
		t.Fatalf("unexpected response tasks: %#v", response.Tasks)
	}
	if response.RunId != "run-1" {
		t.Fatalf("unexpected response run id: %q", response.RunId)
	}
	if storedRequest.Tasks[0].Name != request.Tasks[0].Name {
		t.Fatalf("request was not passed to store: got task %q want %q", storedRequest.Tasks[0].Name, request.Tasks[0].Name)
	}
}

func TestLoadConfigurationValidationError(t *testing.T) {
	t.Parallel()

	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		createRunFunc: func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
			t.Fatal("store should not be called on validation error")
			return postgres.CreateRunResult{}, nil
		},
	})

	_, _, err := service.LoadConfiguration(context.Background(), controllerapi.LoadConfigurationRequest{}, "tester")
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}

	var validationErr ValidationError
	if !errors.As(err, &validationErr) {
		t.Fatalf("expected ValidationError, got %T", err)
	}
}

func TestLoadConfigurationUnsupportedProfileType(t *testing.T) {
	t.Parallel()

	request := controllerapi.LoadConfigurationRequest{
		Tasks: []controllerapi.Task{
			{
				Name:        "task",
				Description: "description",
				Url:         "https://example.com",
				Methods: []controllerapi.Method{
					{
						Method:      "GET",
						Body:        map[string]any{},
						Headers:     []controllerapi.Header{},
						LoadProfile: controllerapi.LoadProfile{},
					},
				},
			},
		},
	}

	service := NewLoadConfigurationService(stubLoadConfigurationStore{
		createRunFunc: func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
			return postgres.CreateRunResult{}, nil
		},
	})

	_, _, err := service.LoadConfiguration(context.Background(), request, "tester")
	if err == nil {
		t.Fatal("expected error for missing loadProfile.profileType, got nil")
	}
}

func validLoadConfigurationRequest(t *testing.T) controllerapi.LoadConfigurationRequest {
	t.Helper()

	loadProfile := controllerapi.LoadProfile{}
	if err := loadProfile.FromUniformLoadProfile(controllerapi.UniformLoadProfile{
		TargetRps:       25,
		DurationSeconds: 15,
	}); err != nil {
		t.Fatalf("prepare load profile: %v", err)
	}

	queryParameters := []controllerapi.QueryParameter{
		{Name: "limit", Value: "10"},
	}

	return controllerapi.LoadConfigurationRequest{
		Tasks: []controllerapi.Task{
			{
				Name:        "get-users",
				Description: "load users endpoint",
				Url:         "https://example.com/api/users",
				Methods: []controllerapi.Method{
					{
						Method:          controllerapi.GET,
						Body:            map[string]any{},
						Headers:         []controllerapi.Header{{Name: "Accept", Value: "application/json"}},
						QueryParameters: &queryParameters,
						LoadProfile:     loadProfile,
					},
				},
			},
		},
	}
}

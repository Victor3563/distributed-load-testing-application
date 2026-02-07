package service

import (
	"context"
	"errors"
	"testing"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode"
)

type stubLoadConfigurationStore struct {
	createRunFunc            func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error)
	listRunsFunc             func(ctx context.Context, options postgres.ListRunsOptions) ([]postgres.RunSummary, error)
	getRunDetailsFunc        func(ctx context.Context, runID string) (postgres.RunDetails, error)
	getRunResultsFunc        func(ctx context.Context, runID string) (postgres.RunResults, error)
	getRunStateFunc          func(ctx context.Context, runID string) (postgres.RunOrchestrationState, error)
	updateRunLifecycleFunc   func(ctx context.Context, input postgres.UpdateRunLifecycleInput) error
	listNodesFunc            func(ctx context.Context, options postgres.ListNodesOptions) ([]postgres.NodeRecord, error)
	listRunParticipantsFunc  func(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error)
	registerHeartbeatFunc    func(ctx context.Context, input postgres.NodeHeartbeatInput) error
	upsertParticipantFunc    func(ctx context.Context, input postgres.ParticipantStateInput) error
	saveRunResultFunc        func(ctx context.Context, input postgres.RunResultInput) error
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

func (s stubLoadConfigurationStore) GetRunOrchestrationState(ctx context.Context, runID string) (postgres.RunOrchestrationState, error) {
	if s.getRunStateFunc == nil {
		return postgres.RunOrchestrationState{}, nil
	}
	return s.getRunStateFunc(ctx, runID)
}

func (s stubLoadConfigurationStore) UpdateRunLifecycle(ctx context.Context, input postgres.UpdateRunLifecycleInput) error {
	if s.updateRunLifecycleFunc == nil {
		return nil
	}
	return s.updateRunLifecycleFunc(ctx, input)
}

func (s stubLoadConfigurationStore) ListNodes(ctx context.Context, options postgres.ListNodesOptions) ([]postgres.NodeRecord, error) {
	if s.listNodesFunc == nil {
		return nil, nil
	}
	return s.listNodesFunc(ctx, options)
}

func (s stubLoadConfigurationStore) ListRunParticipants(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error) {
	if s.listRunParticipantsFunc == nil {
		return nil, nil
	}
	return s.listRunParticipantsFunc(ctx, runID)
}

func (s stubLoadConfigurationStore) RegisterNodeHeartbeat(ctx context.Context, input postgres.NodeHeartbeatInput) error {
	if s.registerHeartbeatFunc == nil {
		return nil
	}
	return s.registerHeartbeatFunc(ctx, input)
}

func (s stubLoadConfigurationStore) UpsertParticipantState(ctx context.Context, input postgres.ParticipantStateInput) error {
	if s.upsertParticipantFunc == nil {
		return nil
	}
	return s.upsertParticipantFunc(ctx, input)
}

func (s stubLoadConfigurationStore) SaveRunResult(ctx context.Context, input postgres.RunResultInput) error {
	if s.saveRunResultFunc == nil {
		return nil
	}
	return s.saveRunResultFunc(ctx, input)
}

type stubAssignmentPublisher struct {
	publishFunc func(ctx context.Context, assignment loadnode.Assignment) error
}

func (s stubAssignmentPublisher) PublishAssignment(ctx context.Context, assignment loadnode.Assignment) error {
	return s.publishFunc(ctx, assignment)
}

type stubNodeClient struct {
	getStatusFunc func(ctx context.Context, advertisedAddr string) (NodeStatus, error)
	startRunFunc  func(ctx context.Context, advertisedAddr, runID string) error
	getMetricsFunc func(ctx context.Context, advertisedAddr string) (NodeMetrics, error)
}

func (s stubNodeClient) GetStatus(ctx context.Context, advertisedAddr string) (NodeStatus, error) {
	return s.getStatusFunc(ctx, advertisedAddr)
}

func (s stubNodeClient) StartRun(ctx context.Context, advertisedAddr, runID string) error {
	if s.startRunFunc == nil {
		return nil
	}
	return s.startRunFunc(ctx, advertisedAddr, runID)
}

func (s stubNodeClient) GetMetrics(ctx context.Context, advertisedAddr string) (NodeMetrics, error) {
	if s.getMetricsFunc == nil {
		return NodeMetrics{}, nil
	}
	return s.getMetricsFunc(ctx, advertisedAddr)
}

func TestLoadConfigurationSuccess(t *testing.T) {
	t.Parallel()

	request := validLoadConfigurationRequest(t)
	var storedRequest controllerapi.LoadConfigurationRequest
	var queuedStatuses []string
	var participantNode string
	var publishedAssignment loadnode.Assignment
	service := NewLoadConfigurationService(Config{
		Now: func() time.Time {
			return time.Date(2026, time.March, 30, 12, 0, 0, 0, time.UTC)
		},
		Store: stubLoadConfigurationStore{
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
			listNodesFunc: func(ctx context.Context, options postgres.ListNodesOptions) ([]postgres.NodeRecord, error) {
				return []postgres.NodeRecord{
					{
						NodeKey:         "node-1",
						DisplayName:     "Node 1",
						AdvertisedAddr:  "http://node-1:8081",
						LastHeartbeatAt: timePtr(time.Date(2026, time.March, 30, 11, 59, 55, 0, time.UTC)),
					},
				}, nil
			},
			registerHeartbeatFunc: func(ctx context.Context, input postgres.NodeHeartbeatInput) error {
				return nil
			},
			updateRunLifecycleFunc: func(ctx context.Context, input postgres.UpdateRunLifecycleInput) error {
				queuedStatuses = append(queuedStatuses, input.Status)
				return nil
			},
			upsertParticipantFunc: func(ctx context.Context, input postgres.ParticipantStateInput) error {
				participantNode = input.NodeKey
				return nil
			},
		},
		Publisher: stubAssignmentPublisher{
			publishFunc: func(ctx context.Context, assignment loadnode.Assignment) error {
				publishedAssignment = assignment
				return nil
			},
		},
		NodeClient: stubNodeClient{
			getStatusFunc: func(ctx context.Context, advertisedAddr string) (NodeStatus, error) {
				return NodeStatus{State: "created"}, nil
			},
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
	if storedRequest.Tasks[0].Name != request.Tasks[0].Name {
		t.Fatalf("request was not passed to store: got task %q want %q", storedRequest.Tasks[0].Name, request.Tasks[0].Name)
	}
	if participantNode != "node-1" {
		t.Fatalf("participant node = %q, want %q", participantNode, "node-1")
	}
	if len(queuedStatuses) != 2 || queuedStatuses[0] != "queued" || queuedStatuses[1] != "waiting_for_nodes" {
		t.Fatalf("unexpected run statuses during dispatch: %#v", queuedStatuses)
	}
	if publishedAssignment.RunID != "run-1" {
		t.Fatalf("assignment runID = %q, want %q", publishedAssignment.RunID, "run-1")
	}
	if len(publishedAssignment.TargetNodeIDs) != 1 || publishedAssignment.TargetNodeIDs[0] != "node-1" {
		t.Fatalf("unexpected assignment target nodes: %#v", publishedAssignment.TargetNodeIDs)
	}
}

func TestLoadConfigurationValidationError(t *testing.T) {
	t.Parallel()

	service := NewLoadConfigurationService(Config{
		Store: stubLoadConfigurationStore{
			createRunFunc: func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
				t.Fatal("store should not be called on validation error")
				return postgres.CreateRunResult{}, nil
			},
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

	service := NewLoadConfigurationService(Config{
		Store: stubLoadConfigurationStore{
			createRunFunc: func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
				return postgres.CreateRunResult{}, nil
			},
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

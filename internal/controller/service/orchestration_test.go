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

func TestUpdateNodeStatusReadyStartsRun(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 30, 12, 0, 0, 0, time.UTC)
	var startedRun string
	var updatedStatuses []string

	svc := NewLoadConfigurationService(Config{
		Now: func() time.Time { return now },
		Store: stubLoadConfigurationStore{
			upsertParticipantFunc: func(ctx context.Context, input postgres.ParticipantStateInput) error {
				if input.CurrentState != "ready" {
					t.Fatalf("unexpected participant state %q", input.CurrentState)
				}
				return nil
			},
			getRunStateFunc: func(ctx context.Context, runID string) (postgres.RunOrchestrationState, error) {
				return postgres.RunOrchestrationState{ID: runID, Status: "waiting_for_nodes"}, nil
			},
			listRunParticipantsFunc: func(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error) {
				return []postgres.ParticipantRecord{
					{
						RunID:          runID,
						NodeKey:        "node-1",
						AdvertisedAddr: "http://node-1:8081",
						Included:       true,
						CurrentState:   "ready",
						CurrentAttempt: 1,
					},
				}, nil
			},
			updateRunLifecycleFunc: func(ctx context.Context, input postgres.UpdateRunLifecycleInput) error {
				updatedStatuses = append(updatedStatuses, input.Status)
				return nil
			},
		},
		NodeClient: stubNodeClient{
			getStatusFunc: func(ctx context.Context, advertisedAddr string) (NodeStatus, error) {
				return NodeStatus{State: "ready"}, nil
			},
			startRunFunc: func(ctx context.Context, advertisedAddr, runID string) error {
				startedRun = runID
				return nil
			},
		},
	})

	err := svc.UpdateNodeStatus(context.Background(), "node-1", controllerapi.StatusUpdate{
		RunId:     "run-1",
		Status:    controllerapi.NodeStateReady,
		Timestamp: now,
	})
	if err != nil {
		t.Fatalf("UpdateNodeStatus() error = %v", err)
	}

	if startedRun != "run-1" {
		t.Fatalf("startedRun = %q, want %q", startedRun, "run-1")
	}
	if len(updatedStatuses) == 0 || updatedStatuses[0] != "starting" {
		t.Fatalf("unexpected run lifecycle updates: %#v", updatedStatuses)
	}
}

func TestUpdateNodeStatusFinishedSavesResults(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 30, 12, 0, 0, 0, time.UTC)
	var savedResult postgres.RunResultInput

	svc := NewLoadConfigurationService(Config{
		Now: func() time.Time { return now },
		Store: stubLoadConfigurationStore{
			upsertParticipantFunc: func(ctx context.Context, input postgres.ParticipantStateInput) error {
				return nil
			},
			getRunStateFunc: func(ctx context.Context, runID string) (postgres.RunOrchestrationState, error) {
				return postgres.RunOrchestrationState{ID: runID, Status: "running"}, nil
			},
			listRunParticipantsFunc: func(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error) {
				return []postgres.ParticipantRecord{
					{
						RunID:          runID,
						NodeKey:        "node-1",
						DisplayName:    "Node 1",
						AdvertisedAddr: "http://node-1:8081",
						Included:       true,
						CurrentState:   "finished",
						CurrentAttempt: 1,
					},
				}, nil
			},
			saveRunResultFunc: func(ctx context.Context, input postgres.RunResultInput) error {
				savedResult = input
				return nil
			},
		},
		NodeClient: stubNodeClient{
			getStatusFunc: func(ctx context.Context, advertisedAddr string) (NodeStatus, error) {
				return NodeStatus{}, nil
			},
			getMetricsFunc: func(ctx context.Context, advertisedAddr string) (NodeMetrics, error) {
				return NodeMetrics{
					TotalRequests: 100,
					TotalErrors:   2,
					StatusCodes: map[int]int64{
						200: 98,
					},
				}, nil
			},
		},
	})

	err := svc.UpdateNodeStatus(context.Background(), "node-1", controllerapi.StatusUpdate{
		RunId:     "run-2",
		Status:    controllerapi.NodeStateFinished,
		Timestamp: now,
	})
	if err != nil {
		t.Fatalf("UpdateNodeStatus() error = %v", err)
	}

	if savedResult.RunID != "run-2" {
		t.Fatalf("savedResult.RunID = %q, want %q", savedResult.RunID, "run-2")
	}
	if savedResult.FinalStatus != "finished" {
		t.Fatalf("savedResult.FinalStatus = %q, want %q", savedResult.FinalStatus, "finished")
	}
	if len(savedResult.NodeResults) != 1 {
		t.Fatalf("node result count = %d, want 1", len(savedResult.NodeResults))
	}
	if savedResult.NodeResults[0].FinalState != "finished" {
		t.Fatalf("node final state = %q, want %q", savedResult.NodeResults[0].FinalState, "finished")
	}
}

func TestUpdateNodeStatusRunningMarksRunRunning(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, time.March, 30, 12, 0, 0, 0, time.UTC)
	var updatedStatuses []string

	svc := NewLoadConfigurationService(Config{
		Now: func() time.Time { return now },
		Store: stubLoadConfigurationStore{
			upsertParticipantFunc: func(ctx context.Context, input postgres.ParticipantStateInput) error {
				if input.CurrentState != "running" {
					t.Fatalf("unexpected participant state %q", input.CurrentState)
				}
				return nil
			},
			getRunStateFunc: func(ctx context.Context, runID string) (postgres.RunOrchestrationState, error) {
				return postgres.RunOrchestrationState{ID: runID, Status: "starting"}, nil
			},
			listRunParticipantsFunc: func(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error) {
				return []postgres.ParticipantRecord{
					{
						RunID:          runID,
						NodeKey:        "node-1",
						AdvertisedAddr: "http://node-1:8081",
						Included:       true,
						CurrentState:   "running",
						CurrentAttempt: 1,
					},
				}, nil
			},
			updateRunLifecycleFunc: func(ctx context.Context, input postgres.UpdateRunLifecycleInput) error {
				updatedStatuses = append(updatedStatuses, input.Status)
				return nil
			},
		},
	})

	err := svc.UpdateNodeStatus(context.Background(), "node-1", controllerapi.StatusUpdate{
		RunId:     "run-3",
		Status:    controllerapi.NodeStateRunning,
		Timestamp: now,
	})
	if err != nil {
		t.Fatalf("UpdateNodeStatus() error = %v", err)
	}

	if len(updatedStatuses) != 1 || updatedStatuses[0] != "running" {
		t.Fatalf("unexpected run lifecycle updates: %#v", updatedStatuses)
	}
}

func TestStartRunConflictsWhenNodesAreNotReady(t *testing.T) {
	t.Parallel()

	svc := NewLoadConfigurationService(Config{
		Store: stubLoadConfigurationStore{
			getRunStateFunc: func(ctx context.Context, runID string) (postgres.RunOrchestrationState, error) {
				return postgres.RunOrchestrationState{ID: runID, Status: "waiting_for_nodes"}, nil
			},
			listRunParticipantsFunc: func(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error) {
				return []postgres.ParticipantRecord{
					{
						RunID:          runID,
						NodeKey:        "node-1",
						AdvertisedAddr: "http://node-1:8081",
						Included:       true,
						CurrentState:   "preparing",
						CurrentAttempt: 1,
					},
				}, nil
			},
		},
		NodeClient: stubNodeClient{
			getStatusFunc: func(ctx context.Context, advertisedAddr string) (NodeStatus, error) {
				return NodeStatus{State: "preparing"}, nil
			},
		},
	})

	_, err := svc.StartRun(context.Background(), "run-4")
	if err == nil {
		t.Fatal("expected conflict error, got nil")
	}

	var conflictErr ConflictError
	if !errors.As(err, &conflictErr) {
		t.Fatalf("expected ConflictError, got %T", err)
	}
}

func TestLoadConfigurationFailsWhenNoHealthyNodesAvailable(t *testing.T) {
	t.Parallel()

	request := validLoadConfigurationRequest(t)
	var savedFailure postgres.RunResultInput

	svc := NewLoadConfigurationService(Config{
		Now: func() time.Time {
			return time.Date(2026, time.March, 30, 12, 0, 0, 0, time.UTC)
		},
		Store: stubLoadConfigurationStore{
			createRunFunc: func(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error) {
				return postgres.CreateRunResult{RunID: "run-5", TaskIDs: []string{"task-1"}}, nil
			},
			listNodesFunc: func(ctx context.Context, options postgres.ListNodesOptions) ([]postgres.NodeRecord, error) {
				return nil, nil
			},
			saveRunResultFunc: func(ctx context.Context, input postgres.RunResultInput) error {
				savedFailure = input
				return nil
			},
		},
		Publisher: stubAssignmentPublisher{
			publishFunc: func(ctx context.Context, assignment loadnode.Assignment) error {
				t.Fatal("publisher should not be called when there are no healthy nodes")
				return nil
			},
		},
		NodeClient: stubNodeClient{
			getStatusFunc: func(ctx context.Context, advertisedAddr string) (NodeStatus, error) {
				return NodeStatus{}, nil
			},
		},
	})

	_, _, err := svc.LoadConfiguration(context.Background(), request, "tester")
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if savedFailure.RunID != "run-5" {
		t.Fatalf("saved failure run id = %q, want %q", savedFailure.RunID, "run-5")
	}
	if savedFailure.FinalStatus != "failed" {
		t.Fatalf("saved failure status = %q, want %q", savedFailure.FinalStatus, "failed")
	}
}

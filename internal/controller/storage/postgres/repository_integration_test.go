//go:build integration

package postgres

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestRepositoryCreateRunAndListIntegration(t *testing.T) {
	repo := newIntegrationRepository(t)
	ctx := context.Background()

	request := validIntegrationLoadConfigurationRequest(t)
	result, err := repo.CreateRun(ctx, CreateRunInput{
		Request:     request,
		RequestedBy: "integration-test",
		Metadata: map[string]any{
			"source": "integration-test",
		},
	})
	if err != nil {
		t.Fatalf("CreateRun() error = %v", err)
	}

	if result.RunID == "" {
		t.Fatal("CreateRun() returned empty run id")
	}
	if len(result.TaskIDs) != 1 {
		t.Fatalf("CreateRun() task ids count = %d, want 1", len(result.TaskIDs))
	}

	run, err := repo.GetRun(ctx, result.RunID)
	if err != nil {
		t.Fatalf("GetRun() error = %v", err)
	}
	if run.ID != result.RunID {
		t.Fatalf("GetRun().ID = %q, want %q", run.ID, result.RunID)
	}
	if run.Status != "validated" {
		t.Fatalf("GetRun().Status = %q, want %q", run.Status, "validated")
	}
	if run.TaskCount != 1 {
		t.Fatalf("GetRun().TaskCount = %d, want 1", run.TaskCount)
	}
	if run.ConfigurationHash == "" {
		t.Fatal("GetRun().ConfigurationHash should not be empty")
	}

	runs, err := repo.ListRuns(ctx, ListRunsOptions{Limit: 10})
	if err != nil {
		t.Fatalf("ListRuns() error = %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("ListRuns() count = %d, want 1", len(runs))
	}

	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_runs", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_tasks", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_methods", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_method_headers", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_method_query_parameters", 1)
}

func TestRepositoryHeartbeatStateAndResultsIntegration(t *testing.T) {
	repo := newIntegrationRepository(t)
	ctx := context.Background()

	request := validIntegrationLoadConfigurationRequest(t)
	run, err := repo.CreateRun(ctx, CreateRunInput{
		Request:     request,
		RequestedBy: "integration-test",
		Metadata:    map[string]any{"source": "integration-test"},
	})
	if err != nil {
		t.Fatalf("CreateRun() error = %v", err)
	}

	heartbeatAt := time.Now().UTC().Truncate(time.Second)
	if err := repo.RegisterNodeHeartbeat(ctx, NodeHeartbeatInput{
		NodeKey:        "node-1",
		DisplayName:    "Load node 1",
		AdvertisedAddr: "10.0.0.11:8081",
		Status:         "alive",
		SourceIP:       "127.0.0.1",
		Metadata:       map[string]any{"region": "local"},
		Payload:        map[string]any{"healthy": true},
		HeartbeatAt:    heartbeatAt,
	}); err != nil {
		t.Fatalf("RegisterNodeHeartbeat() error = %v", err)
	}

	if err := repo.UpsertParticipantState(ctx, ParticipantStateInput{
		RunID:               run.RunID,
		NodeKey:             "node-1",
		DisplayName:         "Load node 1",
		AdvertisedAddr:      "10.0.0.11:8081",
		Included:            true,
		AssignmentVersion:   1,
		AssignedWeight:      float64Ptr(1),
		CurrentState:        "ready",
		CurrentAttempt:      1,
		LastHeartbeatAt:     timePtr(heartbeatAt),
		AssignmentMetadata:  map[string]any{"bucket": 1},
		TransitionSource:    "node",
		TransitionReason:    stringPtr("preparation complete"),
		TransitionDetails:   map[string]any{"step": "prepare"},
		TransitionTimestamp: heartbeatAt,
	}); err != nil {
		t.Fatalf("UpsertParticipantState(ready) error = %v", err)
	}

	runningAt := heartbeatAt.Add(5 * time.Second)
	if err := repo.UpsertParticipantState(ctx, ParticipantStateInput{
		RunID:               run.RunID,
		NodeKey:             "node-1",
		Included:            true,
		AssignmentVersion:   1,
		AssignedWeight:      float64Ptr(1),
		CurrentState:        "running",
		CurrentAttempt:      1,
		LastHeartbeatAt:     timePtr(runningAt),
		AssignmentMetadata:  map[string]any{"bucket": 1},
		TransitionSource:    "controller",
		TransitionReason:    stringPtr("global start"),
		TransitionDetails:   map[string]any{"command": "start"},
		TransitionTimestamp: runningAt,
	}); err != nil {
		t.Fatalf("UpsertParticipantState(running) error = %v", err)
	}

	completedAt := runningAt.Add(10 * time.Second)
	reportLocation := "s3://reports/run-1/node-1.json"
	totalRequests := int64(100)
	successfulRequests := int64(98)
	failedRequests := int64(2)
	if err := repo.SaveRunResult(ctx, RunResultInput{
		RunID:              run.RunID,
		FinalStatus:        "finished",
		TotalRequests:      &totalRequests,
		SuccessfulRequests: &successfulRequests,
		FailedRequests:     &failedRequests,
		Summary:            map[string]any{"rps": 10},
		Artifacts:          map[string]any{"dashboard": "grafana"},
		CompletedAt:        timePtr(completedAt),
		NodeResults: []NodeRunResultInput{
			{
				NodeKey:            "node-1",
				DisplayName:        "Load node 1",
				AdvertisedAddr:     "10.0.0.11:8081",
				FinalState:         "finished",
				TotalRequests:      &totalRequests,
				SuccessfulRequests: &successfulRequests,
				FailedRequests:     &failedRequests,
				Summary:            map[string]any{"node_rps": 10},
				Artifacts:          map[string]any{"raw_report": reportLocation},
				ReportLocation:     &reportLocation,
				CompletedAt:        timePtr(completedAt),
			},
		},
	}); err != nil {
		t.Fatalf("SaveRunResult() error = %v", err)
	}

	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_nodes", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_node_heartbeats", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_participants", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_state_history", 2)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_run_results", 1)
	assertCount(t, ctx, repo, "SELECT count(*) FROM controller_node_run_results", 1)

	var participantState string
	if err := repo.pool.QueryRow(ctx, `SELECT current_state::text FROM controller_run_participants WHERE run_id = $1::uuid`, run.RunID).Scan(&participantState); err != nil {
		t.Fatalf("query participant state: %v", err)
	}
	if participantState != "running" {
		t.Fatalf("participant current_state = %q, want %q", participantState, "running")
	}

	var runStatus string
	if err := repo.pool.QueryRow(ctx, `SELECT status::text FROM controller_runs WHERE id = $1::uuid`, run.RunID).Scan(&runStatus); err != nil {
		t.Fatalf("query run status: %v", err)
	}
	if runStatus != "finished" {
		t.Fatalf("run status = %q, want %q", runStatus, "finished")
	}

	var finalState string
	if err := repo.pool.QueryRow(ctx, `SELECT final_state::text FROM controller_node_run_results WHERE run_id = $1::uuid`, run.RunID).Scan(&finalState); err != nil {
		t.Fatalf("query node final state: %v", err)
	}
	if finalState != "finished" {
		t.Fatalf("node final_state = %q, want %q", finalState, "finished")
	}
}

func TestRepositoryOrchestrationQueriesIntegration(t *testing.T) {
	repo := newIntegrationRepository(t)
	ctx := context.Background()

	request := validIntegrationLoadConfigurationRequest(t)
	run, err := repo.CreateRun(ctx, CreateRunInput{
		Request:     request,
		RequestedBy: "integration-test",
		Metadata:    map[string]any{"source": "integration-test"},
	})
	if err != nil {
		t.Fatalf("CreateRun() error = %v", err)
	}

	heartbeatAt := time.Now().UTC().Truncate(time.Second)
	if err := repo.RegisterNodeHeartbeat(ctx, NodeHeartbeatInput{
		NodeKey:        "node-2",
		DisplayName:    "Load node 2",
		AdvertisedAddr: "10.0.0.12:8081",
		Status:         "healthy",
		Payload:        map[string]any{"state": "created"},
		HeartbeatAt:    heartbeatAt,
	}); err != nil {
		t.Fatalf("RegisterNodeHeartbeat() error = %v", err)
	}

	if err := repo.UpsertParticipantState(ctx, ParticipantStateInput{
		RunID:               run.RunID,
		NodeKey:             "node-2",
		DisplayName:         "Load node 2",
		AdvertisedAddr:      "10.0.0.12:8081",
		Included:            true,
		AssignmentVersion:   2,
		CurrentState:        "ready",
		CurrentAttempt:      1,
		LastHeartbeatAt:     timePtr(heartbeatAt),
		AssignmentMetadata:  map[string]any{"selected": true},
		TransitionSource:    "controller",
		TransitionReason:    stringPtr("node selected"),
		TransitionDetails:   map[string]any{"phase": "selection"},
		TransitionTimestamp: heartbeatAt,
	}); err != nil {
		t.Fatalf("UpsertParticipantState() error = %v", err)
	}

	startSentAt := heartbeatAt.Add(2 * time.Second)
	startedAt := heartbeatAt.Add(3 * time.Second)
	expectedNodeCount := 1
	selectedNodeCount := 1
	readyTimeoutSeconds := 45
	if err := repo.UpdateRunLifecycle(ctx, UpdateRunLifecycleInput{
		RunID:               run.RunID,
		Status:              "running",
		ExpectedNodeCount:   &expectedNodeCount,
		SelectedNodeCount:   &selectedNodeCount,
		StartCommandSentAt:  &startSentAt,
		StartedAt:           &startedAt,
		ReadyTimeoutSeconds: &readyTimeoutSeconds,
		ResultSummary:       map[string]any{"phase": "started"},
	}); err != nil {
		t.Fatalf("UpdateRunLifecycle() error = %v", err)
	}

	state, err := repo.GetRunOrchestrationState(ctx, run.RunID)
	if err != nil {
		t.Fatalf("GetRunOrchestrationState() error = %v", err)
	}
	if state.Status != "running" {
		t.Fatalf("state.Status = %q, want %q", state.Status, "running")
	}
	if state.ReadyTimeoutSeconds == nil || *state.ReadyTimeoutSeconds != 45 {
		t.Fatalf("state.ReadyTimeoutSeconds = %#v, want 45", state.ReadyTimeoutSeconds)
	}
	if state.StartCommandSentAt == nil || !state.StartCommandSentAt.Equal(startSentAt) {
		t.Fatalf("state.StartCommandSentAt = %#v, want %v", state.StartCommandSentAt, startSentAt)
	}

	nodes, err := repo.ListNodes(ctx, ListNodesOptions{Limit: 10})
	if err != nil {
		t.Fatalf("ListNodes() error = %v", err)
	}
	if len(nodes) != 1 {
		t.Fatalf("ListNodes() count = %d, want 1", len(nodes))
	}
	if nodes[0].NodeKey != "node-2" {
		t.Fatalf("nodes[0].NodeKey = %q, want %q", nodes[0].NodeKey, "node-2")
	}

	participants, err := repo.ListRunParticipants(ctx, run.RunID)
	if err != nil {
		t.Fatalf("ListRunParticipants() error = %v", err)
	}
	if len(participants) != 1 {
		t.Fatalf("ListRunParticipants() count = %d, want 1", len(participants))
	}
	if participants[0].CurrentState != "ready" {
		t.Fatalf("participants[0].CurrentState = %q, want %q", participants[0].CurrentState, "ready")
	}
	if selected, ok := participants[0].AssignmentMetadata["selected"].(bool); !ok || !selected {
		t.Fatalf("participants[0].AssignmentMetadata = %#v, want selected=true", participants[0].AssignmentMetadata)
	}
}

func newIntegrationRepository(t *testing.T) *Repository {
	t.Helper()

	ctx := context.Background()
	container, err := tcpostgres.Run(
		ctx,
		"postgres:17-alpine",
		tcpostgres.WithDatabase("controller"),
		tcpostgres.WithUsername("controller"),
		tcpostgres.WithPassword("controller"),
		tcpostgres.WithInitScripts(controllerMigrationPath(t)),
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
	var repo *Repository
	for {
		repo, err = New(ctx, connectionString)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("create repository: %v", err)
		}
		time.Sleep(500 * time.Millisecond)
	}

	t.Cleanup(repo.Close)
	return repo
}

func controllerMigrationPath(t *testing.T) string {
	t.Helper()

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}

	path := filepath.Join(wd, "..", "..", "..", "..", "db", "migrations", "controller", "000001_controller_schema.up.sql")
	absPath, err := filepath.Abs(path)
	if err != nil {
		t.Fatalf("abs migration path: %v", err)
	}

	if _, err := os.Stat(absPath); err != nil {
		t.Fatalf("stat migration path %q: %v", absPath, err)
	}

	return absPath
}

func assertCount(t *testing.T, ctx context.Context, repo *Repository, query string, want int) {
	t.Helper()

	var got int
	if err := repo.pool.QueryRow(ctx, query).Scan(&got); err != nil {
		t.Fatalf("query count %q: %v", query, err)
	}
	if got != want {
		t.Fatalf("count for %q = %d, want %d", query, got, want)
	}
}

func validIntegrationLoadConfigurationRequest(t *testing.T) controllerapi.LoadConfigurationRequest {
	t.Helper()

	loadProfile := controllerapi.LoadProfile{}
	if err := loadProfile.FromUniformLoadProfile(controllerapi.UniformLoadProfile{
		TargetRps:       12,
		DurationSeconds: 20,
	}); err != nil {
		t.Fatalf("prepare load profile: %v", err)
	}

	queryParameters := []controllerapi.QueryParameter{
		{Name: "limit", Value: "50"},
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

func float64Ptr(v float64) *float64 {
	return &v
}

func stringPtr(v string) *string {
	return &v
}

func timePtr(v time.Time) *time.Time {
	return &v
}

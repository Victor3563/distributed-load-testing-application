package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode"
)

const (
	defaultReadyTimeoutSeconds = 30
	defaultHeartbeatFreshness  = 15 * time.Second
)

type AssignmentPublisher interface {
	PublishAssignment(ctx context.Context, assignment loadnode.Assignment) error
}

type NodeClient interface {
	GetStatus(ctx context.Context, advertisedAddr string) (NodeStatus, error)
	StartRun(ctx context.Context, advertisedAddr, runID string) error
	GetMetrics(ctx context.Context, advertisedAddr string) (NodeMetrics, error)
}

type ControllerStore interface {
	CreateRun(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error)
	ListRuns(ctx context.Context, options postgres.ListRunsOptions) ([]postgres.RunSummary, error)
	GetRunDetails(ctx context.Context, runID string) (postgres.RunDetails, error)
	GetRunResults(ctx context.Context, runID string) (postgres.RunResults, error)
	GetRunOrchestrationState(ctx context.Context, runID string) (postgres.RunOrchestrationState, error)
	UpdateRunLifecycle(ctx context.Context, input postgres.UpdateRunLifecycleInput) error
	ListNodes(ctx context.Context, options postgres.ListNodesOptions) ([]postgres.NodeRecord, error)
	ListRunParticipants(ctx context.Context, runID string) ([]postgres.ParticipantRecord, error)
	RegisterNodeHeartbeat(ctx context.Context, input postgres.NodeHeartbeatInput) error
	UpsertParticipantState(ctx context.Context, input postgres.ParticipantStateInput) error
	SaveRunResult(ctx context.Context, input postgres.RunResultInput) error
}

type LoadConfigurationService struct {
	store                 ControllerStore
	publisher             AssignmentPublisher
	nodeClient            NodeClient
	readyTimeoutSeconds   int
	heartbeatFreshness    time.Duration
	now                   func() time.Time
}

type NodeStatus struct {
	State     string
	RunID     string
	LastError string
}

type NodeMetrics struct {
	TotalRequests int64
	TotalErrors   int64
	StatusCodes   map[int]int64
}

type ValidationError struct {
	Message string
}

func (e ValidationError) Error() string {
	return e.Message
}

type ConflictError struct {
	Message string
}

func (e ConflictError) Error() string {
	return e.Message
}

type Config struct {
	Store               ControllerStore
	Publisher           AssignmentPublisher
	NodeClient          NodeClient
	ReadyTimeoutSeconds int
	HeartbeatFreshness  time.Duration
	Now                 func() time.Time
}

func NewLoadConfigurationService(input any) *LoadConfigurationService {
	var cfg Config

	switch typed := input.(type) {
	case Config:
		cfg = typed
	case ControllerStore:
		cfg = Config{Store: typed}
	default:
		panic(fmt.Sprintf("unsupported LoadConfigurationService config type %T", input))
	}

	readyTimeoutSeconds := cfg.ReadyTimeoutSeconds
	if readyTimeoutSeconds <= 0 {
		readyTimeoutSeconds = defaultReadyTimeoutSeconds
	}

	heartbeatFreshness := cfg.HeartbeatFreshness
	if heartbeatFreshness <= 0 {
		heartbeatFreshness = defaultHeartbeatFreshness
	}

	now := cfg.Now
	if now == nil {
		now = func() time.Time { return time.Now().UTC() }
	}

	return &LoadConfigurationService{
		store:               cfg.Store,
		publisher:           cfg.Publisher,
		nodeClient:          cfg.NodeClient,
		readyTimeoutSeconds: readyTimeoutSeconds,
		heartbeatFreshness:  heartbeatFreshness,
		now:                 now,
	}
}

func (s *LoadConfigurationService) LoadConfiguration(
	ctx context.Context,
	req controllerapi.LoadConfigurationRequest,
	requestedBy string,
) (controllerapi.LoadConfigurationResponse, string, error) {
	if err := validateLoadConfiguration(req); err != nil {
		return controllerapi.LoadConfigurationResponse{}, "", err
	}

	result, err := s.store.CreateRun(ctx, postgres.CreateRunInput{
		Request:     req,
		RequestedBy: requestedBy,
		Metadata: map[string]any{
			"source": "http_api",
		},
	})
	if err != nil {
		return controllerapi.LoadConfigurationResponse{}, "", fmt.Errorf("persist load configuration: %w", err)
	}

	if s.publisher != nil || s.nodeClient != nil {
		if s.publisher == nil || s.nodeClient == nil {
			return controllerapi.LoadConfigurationResponse{}, "", errors.New("run orchestration requires both assignment publisher and node client")
		}

		if err := s.dispatchRun(ctx, result.RunID, req); err != nil {
			return controllerapi.LoadConfigurationResponse{}, "", err
		}
	}

	return controllerapi.LoadConfigurationResponse{
		RunId: result.RunID,
		Tasks: result.TaskIDs,
	}, result.RunID, nil
}

func (s *LoadConfigurationService) RegisterNodeHeartbeat(
	ctx context.Context,
	nodeID string,
	req controllerapi.HeartbeatUpdate,
	sourceIP string,
) error {
	if strings.TrimSpace(nodeID) == "" {
		return ValidationError{Message: "nodeId is required"}
	}

	payload := cloneMap(req.Payload)
	if runID := derefString(req.RunId); runID != "" {
		payload["runId"] = runID
	}
	if lastError := derefString(req.LastError); lastError != "" {
		payload["lastError"] = lastError
	}

	return s.store.RegisterNodeHeartbeat(ctx, postgres.NodeHeartbeatInput{
		NodeKey:        nodeID,
		DisplayName:    derefString(req.DisplayName),
		AdvertisedAddr: derefString(req.AdvertisedAddr),
		Status:         strings.TrimSpace(req.Status),
		SourceIP:       sourceIP,
		Metadata:       cloneMap(req.Metadata),
		Payload:        payload,
		HeartbeatAt:    req.Timestamp.UTC(),
	})
}

func (s *LoadConfigurationService) UpdateNodeStatus(
	ctx context.Context,
	nodeID string,
	req controllerapi.StatusUpdate,
) error {
	if strings.TrimSpace(nodeID) == "" {
		return ValidationError{Message: "nodeId is required"}
	}
	if !req.Status.Valid() {
		return ValidationError{Message: "status is invalid"}
	}

	included := req.Status != controllerapi.NodeStateSkipped
	var exclusionReason *string
	if !included {
		exclusionReason = stringPtr("node skipped the assignment")
	}

	var transitionReason *string
	if req.Error != nil && strings.TrimSpace(*req.Error) != "" {
		transitionReason = stringPtr(strings.TrimSpace(*req.Error))
	}

	if err := s.store.UpsertParticipantState(ctx, postgres.ParticipantStateInput{
		RunID:               req.RunId,
		NodeKey:             nodeID,
		Included:            included,
		AssignmentVersion:   valueOrDefault(req.AssignmentVersion, 1),
		ExclusionReason:     exclusionReason,
		CurrentState:        string(req.Status),
		CurrentAttempt:      valueOrDefault(req.Attempt, 1),
		LastHeartbeatAt:     timePtr(req.Timestamp.UTC()),
		LastError:           cloneStringPtr(req.Error),
		AssignmentMetadata:  cloneMap(req.Details),
		TransitionSource:    "node",
		TransitionReason:    transitionReason,
		TransitionDetails:   cloneMap(req.Details),
		TransitionTimestamp: req.Timestamp.UTC(),
	}); err != nil {
		return fmt.Errorf("persist node status: %w", err)
	}

	if err := s.evaluateRun(ctx, req.RunId); err != nil {
		return err
	}

	return nil
}

func (s *LoadConfigurationService) StartRun(
	ctx context.Context,
	runID string,
) (controllerapi.StartRunResponse, error) {
	if strings.TrimSpace(runID) == "" {
		return controllerapi.StartRunResponse{}, ValidationError{Message: "runId is required"}
	}

	if err := s.startRunInternal(ctx, runID); err != nil {
		return controllerapi.StartRunResponse{}, err
	}

	return controllerapi.StartRunResponse{Status: controllerapi.Starting}, nil
}

func (s *LoadConfigurationService) dispatchRun(
	ctx context.Context,
	runID string,
	req controllerapi.LoadConfigurationRequest,
) error {
	if s.publisher == nil {
		return errors.New("assignment publisher is not configured")
	}
	if s.nodeClient == nil {
		return errors.New("node client is not configured")
	}

	nodes, err := s.selectHealthyNodes(ctx)
	if err != nil {
		_ = s.markRunFailed(ctx, runID, err.Error())
		return err
	}
	if len(nodes) == 0 {
		err := errors.New("no healthy nodes available for the run")
		_ = s.markRunFailed(ctx, runID, err.Error())
		return err
	}

	now := s.now()
	expectedCount := len(nodes)
	selectedCount := len(nodes)

	if err := s.store.UpdateRunLifecycle(ctx, postgres.UpdateRunLifecycleInput{
		RunID:               runID,
		Status:              "queued",
		ExpectedNodeCount:   &expectedCount,
		SelectedNodeCount:   &selectedCount,
		ScheduledAt:         &now,
		ReadyTimeoutSeconds: intPtr(s.readyTimeoutSeconds),
	}); err != nil {
		return fmt.Errorf("queue run: %w", err)
	}

	for _, node := range nodes {
		if err := s.store.UpsertParticipantState(ctx, postgres.ParticipantStateInput{
			RunID:               runID,
			NodeKey:             node.NodeKey,
			DisplayName:         node.DisplayName,
			AdvertisedAddr:      node.AdvertisedAddr,
			Included:            true,
			AssignmentVersion:   1,
			CurrentState:        "created",
			CurrentAttempt:      1,
			LastHeartbeatAt:     node.LastHeartbeatAt,
			AssignmentMetadata:  map[string]any{"selectionSource": "controller"},
			TransitionSource:    "controller",
			TransitionReason:    stringPtr("node selected for run"),
			TransitionDetails:   map[string]any{"phase": "selection"},
			TransitionTimestamp: now,
		}); err != nil {
			return fmt.Errorf("create run participant for node %s: %w", node.NodeKey, err)
		}
	}

	assignment, err := toNodeAssignment(runID, s.readyTimeoutSeconds, req, nodes, now)
	if err != nil {
		_ = s.markRunFailed(ctx, runID, err.Error())
		return fmt.Errorf("build assignment: %w", err)
	}

	if err := s.publisher.PublishAssignment(ctx, assignment); err != nil {
		_ = s.markRunFailed(ctx, runID, err.Error())
		return fmt.Errorf("publish assignment: %w", err)
	}

	if err := s.store.UpdateRunLifecycle(ctx, postgres.UpdateRunLifecycleInput{
		RunID:               runID,
		Status:              "waiting_for_nodes",
		ExpectedNodeCount:   &expectedCount,
		SelectedNodeCount:   &selectedCount,
		ScheduledAt:         &now,
		ReadyTimeoutSeconds: intPtr(s.readyTimeoutSeconds),
	}); err != nil {
		return fmt.Errorf("mark run waiting_for_nodes: %w", err)
	}

	return nil
}

func (s *LoadConfigurationService) selectHealthyNodes(ctx context.Context) ([]postgres.NodeRecord, error) {
	nodes, err := s.store.ListNodes(ctx, postgres.ListNodesOptions{Limit: 100})
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}

	now := s.now()
	healthy := make([]postgres.NodeRecord, 0, len(nodes))
	for _, node := range nodes {
		if strings.TrimSpace(node.AdvertisedAddr) == "" {
			continue
		}
		if node.LastHeartbeatAt == nil || now.Sub(*node.LastHeartbeatAt) > s.heartbeatFreshness {
			continue
		}

		status, err := s.nodeClient.GetStatus(ctx, node.AdvertisedAddr)
		if err != nil {
			_ = s.store.RegisterNodeHeartbeat(ctx, postgres.NodeHeartbeatInput{
				NodeKey:        node.NodeKey,
				DisplayName:    node.DisplayName,
				AdvertisedAddr: node.AdvertisedAddr,
				Status:         "unreachable",
				Payload:        map[string]any{"error": err.Error()},
				HeartbeatAt:    now,
			})
			continue
		}

		_ = s.store.RegisterNodeHeartbeat(ctx, postgres.NodeHeartbeatInput{
			NodeKey:        node.NodeKey,
			DisplayName:    node.DisplayName,
			AdvertisedAddr: node.AdvertisedAddr,
			Status:         "healthy",
			Payload: map[string]any{
				"state":     status.State,
				"runId":     status.RunID,
				"lastError": status.LastError,
			},
			HeartbeatAt: now,
		})
		healthy = append(healthy, node)
	}

	return healthy, nil
}

func (s *LoadConfigurationService) evaluateRun(ctx context.Context, runID string) error {
	runState, err := s.store.GetRunOrchestrationState(ctx, runID)
	if err != nil {
		return fmt.Errorf("load run state: %w", err)
	}
	if isFinalRunStatus(runState.Status) {
		return nil
	}

	participants, err := s.store.ListRunParticipants(ctx, runID)
	if err != nil {
		return fmt.Errorf("load run participants: %w", err)
	}
	included := includedParticipants(participants)
	if len(included) == 0 {
		return nil
	}

	if allParticipantsInState(included, "ready") && runState.Status == "waiting_for_nodes" {
		return s.startRunInternal(ctx, runID)
	}

	if anyParticipantInStates(included, "running") && runState.Status == "starting" {
		now := s.now()
		return s.store.UpdateRunLifecycle(ctx, postgres.UpdateRunLifecycleInput{
			RunID:     runID,
			Status:    "running",
			StartedAt: &now,
		})
	}

	if anyParticipantInStates(included, "failed", "timed_out") && runState.Status != "running" && runState.Status != "starting" {
		return s.finalizeRun(ctx, runID, "failed", included)
	}

	if allParticipantsTerminal(included) {
		finalStatus := "finished"
		if anyParticipantInStates(included, "failed", "timed_out") {
			finalStatus = "failed"
		}
		return s.finalizeRun(ctx, runID, finalStatus, included)
	}

	return nil
}

func (s *LoadConfigurationService) startRunInternal(ctx context.Context, runID string) error {
	if s.nodeClient == nil {
		return errors.New("node client is not configured")
	}

	runState, err := s.store.GetRunOrchestrationState(ctx, runID)
	if err != nil {
		return fmt.Errorf("load run state: %w", err)
	}
	if isFinalRunStatus(runState.Status) {
		return ConflictError{Message: fmt.Sprintf("run %s is already in terminal state %s", runID, runState.Status)}
	}

	participants, err := s.store.ListRunParticipants(ctx, runID)
	if err != nil {
		return fmt.Errorf("load run participants: %w", err)
	}
	included := includedParticipants(participants)
	if len(included) == 0 {
		return ConflictError{Message: "run has no selected participants"}
	}
	if !allParticipantsInState(included, "ready") {
		return ConflictError{Message: "not all selected nodes are ready"}
	}

	now := s.now()
	if err := s.store.UpdateRunLifecycle(ctx, postgres.UpdateRunLifecycleInput{
		RunID:              runID,
		Status:             "starting",
		StartCommandSentAt: &now,
	}); err != nil {
		return fmt.Errorf("mark run starting: %w", err)
	}

	var startErrs []string
	for _, participant := range included {
		status, err := s.nodeClient.GetStatus(ctx, participant.AdvertisedAddr)
		if err != nil {
			startErrs = append(startErrs, fmt.Sprintf("%s: %v", participant.NodeKey, err))
			_ = s.markParticipantTimedOut(ctx, runID, participant, err.Error())
			continue
		}
		if status.State != "ready" && status.State != "running" {
			msg := fmt.Sprintf("node %s is in state %s", participant.NodeKey, status.State)
			startErrs = append(startErrs, msg)
			_ = s.markParticipantTimedOut(ctx, runID, participant, msg)
			continue
		}
		if status.State == "running" {
			continue
		}

		if err := s.nodeClient.StartRun(ctx, participant.AdvertisedAddr, runID); err != nil {
			startErrs = append(startErrs, fmt.Sprintf("%s: %v", participant.NodeKey, err))
			_ = s.markParticipantTimedOut(ctx, runID, participant, err.Error())
		}
	}

	if len(startErrs) > 0 {
		_ = s.finalizeRun(ctx, runID, "failed", included)
		return ConflictError{Message: strings.Join(startErrs, "; ")}
	}

	return nil
}

func (s *LoadConfigurationService) finalizeRun(
	ctx context.Context,
	runID string,
	finalStatus string,
	participants []postgres.ParticipantRecord,
) error {
	now := s.now()
	nodeResults := make([]postgres.NodeRunResultInput, 0, len(participants))

	var totalRequests int64
	var successfulRequests int64
	var failedRequests int64
	stateCounts := make(map[string]int)

	for _, participant := range participants {
		stateCounts[participant.CurrentState]++

		nodeResult := postgres.NodeRunResultInput{
			NodeKey:        participant.NodeKey,
			DisplayName:    participant.DisplayName,
			AdvertisedAddr: participant.AdvertisedAddr,
			FinalState:     participant.CurrentState,
			Summary: map[string]any{
				"state": participant.CurrentState,
			},
			Artifacts:   map[string]any{},
			CompletedAt: &now,
		}

		if participant.LastError != nil && strings.TrimSpace(*participant.LastError) != "" {
			nodeResult.Summary["lastError"] = *participant.LastError
		}

		if participant.AdvertisedAddr != "" && s.nodeClient != nil {
			metrics, err := s.nodeClient.GetMetrics(ctx, participant.AdvertisedAddr)
			if err != nil {
				nodeResult.Summary["metricsError"] = err.Error()
			} else {
				nodeTotal, nodeSuccessful, nodeFailed := summarizeMetrics(metrics)
				nodeResult.TotalRequests = &nodeTotal
				nodeResult.SuccessfulRequests = &nodeSuccessful
				nodeResult.FailedRequests = &nodeFailed
				nodeResult.Summary["statusCodes"] = metrics.StatusCodes
				nodeResult.Summary["transportErrors"] = metrics.TotalErrors

				totalRequests += nodeTotal
				successfulRequests += nodeSuccessful
				failedRequests += nodeFailed
			}
		}

		nodeResults = append(nodeResults, nodeResult)
	}

	runSummary := map[string]any{
		"stateCounts": stateCounts,
		"nodeCount":   len(participants),
	}

	return s.store.SaveRunResult(ctx, postgres.RunResultInput{
		RunID:              runID,
		FinalStatus:        finalStatus,
		TotalRequests:      &totalRequests,
		SuccessfulRequests: &successfulRequests,
		FailedRequests:     &failedRequests,
		Summary:            runSummary,
		Artifacts:          map[string]any{},
		CompletedAt:        &now,
		NodeResults:        nodeResults,
	})
}

func (s *LoadConfigurationService) markParticipantTimedOut(
	ctx context.Context,
	runID string,
	participant postgres.ParticipantRecord,
	reason string,
) error {
	now := s.now()
	return s.store.UpsertParticipantState(ctx, postgres.ParticipantStateInput{
		RunID:               runID,
		NodeKey:             participant.NodeKey,
		DisplayName:         participant.DisplayName,
		AdvertisedAddr:      participant.AdvertisedAddr,
		Included:            true,
		AssignmentVersion:   participant.AssignmentVersion,
		CurrentState:        "timed_out",
		CurrentAttempt:      participant.CurrentAttempt,
		LastHeartbeatAt:     &now,
		LastError:           stringPtr(reason),
		AssignmentMetadata:  participant.AssignmentMetadata,
		TransitionSource:    "controller",
		TransitionReason:    stringPtr(reason),
		TransitionDetails:   map[string]any{"phase": "start"},
		TransitionTimestamp: now,
	})
}

func (s *LoadConfigurationService) markRunFailed(ctx context.Context, runID, reason string) error {
	now := s.now()
	totalRequests := int64(0)
	successfulRequests := int64(0)
	failedRequests := int64(0)
	return s.store.SaveRunResult(ctx, postgres.RunResultInput{
		RunID:              runID,
		FinalStatus:        "failed",
		TotalRequests:      &totalRequests,
		SuccessfulRequests: &successfulRequests,
		FailedRequests:     &failedRequests,
		Summary:            map[string]any{"error": reason},
		Artifacts:          map[string]any{},
		CompletedAt:        &now,
	})
}

func validateLoadConfiguration(req controllerapi.LoadConfigurationRequest) error {
	if len(req.Tasks) == 0 {
		return ValidationError{Message: "tasks must contain at least one task"}
	}

	for taskIndex, task := range req.Tasks {
		if strings.TrimSpace(task.Name) == "" {
			return ValidationError{Message: fmt.Sprintf("tasks[%d].name is required", taskIndex)}
		}
		if strings.TrimSpace(task.Description) == "" {
			return ValidationError{Message: fmt.Sprintf("tasks[%d].description is required", taskIndex)}
		}
		if strings.TrimSpace(task.Url) == "" {
			return ValidationError{Message: fmt.Sprintf("tasks[%d].url is required", taskIndex)}
		}
		if len(task.Methods) == 0 {
			return ValidationError{Message: fmt.Sprintf("tasks[%d].methods must contain at least one method", taskIndex)}
		}

		for methodIndex, method := range task.Methods {
			if !method.Method.Valid() {
				return ValidationError{Message: fmt.Sprintf("tasks[%d].methods[%d].method is invalid", taskIndex, methodIndex)}
			}

			loadProfileType, err := detectLoadProfileType(method.LoadProfile)
			if err != nil {
				return ValidationError{Message: fmt.Sprintf("tasks[%d].methods[%d].loadProfile.profileType is required", taskIndex, methodIndex)}
			}

			switch loadProfileType {
			case "uniform", "stepped", "linear_ramp", "spike":
			default:
				return ValidationError{Message: fmt.Sprintf("tasks[%d].methods[%d].loadProfile.profileType is unsupported", taskIndex, methodIndex)}
			}
		}
	}

	return nil
}

func detectLoadProfileType(loadProfile controllerapi.LoadProfile) (string, error) {
	if value, err := loadProfile.ValueByDiscriminator(); err == nil {
		switch typed := value.(type) {
		case controllerapi.UniformLoadProfile:
			if typed.ProfileType.Valid() {
				return string(typed.ProfileType), nil
			}
		case controllerapi.SteppedLoadProfile:
			if typed.ProfileType.Valid() {
				return string(typed.ProfileType), nil
			}
		case controllerapi.LinearRampLoadProfile:
			if typed.ProfileType.Valid() {
				return string(typed.ProfileType), nil
			}
		case controllerapi.SpikeLoadProfile:
			if typed.ProfileType.Valid() {
				return string(typed.ProfileType), nil
			}
		}
	}

	return "", errors.New("profileType not set")
}

func toNodeAssignment(
	runID string,
	readyTimeoutSeconds int,
	req controllerapi.LoadConfigurationRequest,
	nodes []postgres.NodeRecord,
	now time.Time,
) (loadnode.Assignment, error) {
	payload, err := json.Marshal(req)
	if err != nil {
		return loadnode.Assignment{}, fmt.Errorf("marshal controller request: %w", err)
	}

	var configuration loadnode.LoadConfiguration
	if err := json.Unmarshal(payload, &configuration); err != nil {
		return loadnode.Assignment{}, fmt.Errorf("convert configuration for node: %w", err)
	}

	targetNodeIDs := make([]string, 0, len(nodes))
	for _, node := range nodes {
		targetNodeIDs = append(targetNodeIDs, node.NodeKey)
	}

	return loadnode.Assignment{
		RunID:               runID,
		Version:             "v1",
		Attempt:             1,
		PublishedAt:         now,
		ReadyTimeoutSeconds: readyTimeoutSeconds,
		TargetNodeIDs:       targetNodeIDs,
		Configuration:       configuration,
	}, nil
}

func includedParticipants(participants []postgres.ParticipantRecord) []postgres.ParticipantRecord {
	filtered := make([]postgres.ParticipantRecord, 0, len(participants))
	for _, participant := range participants {
		if participant.Included {
			filtered = append(filtered, participant)
		}
	}
	return filtered
}

func allParticipantsInState(participants []postgres.ParticipantRecord, state string) bool {
	if len(participants) == 0 {
		return false
	}
	for _, participant := range participants {
		if participant.CurrentState != state {
			return false
		}
	}
	return true
}

func anyParticipantInStates(participants []postgres.ParticipantRecord, states ...string) bool {
	allowed := make(map[string]struct{}, len(states))
	for _, state := range states {
		allowed[state] = struct{}{}
	}
	for _, participant := range participants {
		if _, ok := allowed[participant.CurrentState]; ok {
			return true
		}
	}
	return false
}

func allParticipantsTerminal(participants []postgres.ParticipantRecord) bool {
	if len(participants) == 0 {
		return false
	}
	for _, participant := range participants {
		if !isTerminalParticipantState(participant.CurrentState) {
			return false
		}
	}
	return true
}

func isTerminalParticipantState(state string) bool {
	switch state {
	case "finished", "failed", "skipped", "timed_out":
		return true
	default:
		return false
	}
}

func isFinalRunStatus(status string) bool {
	switch status {
	case "finished", "failed", "cancelled":
		return true
	default:
		return false
	}
}

func summarizeMetrics(metrics NodeMetrics) (int64, int64, int64) {
	total := metrics.TotalRequests + metrics.TotalErrors
	var successful int64
	for statusCode, count := range metrics.StatusCodes {
		if statusCode >= 200 && statusCode < 300 {
			successful += count
		}
	}
	failed := total - successful
	if failed < 0 {
		failed = 0
	}
	return total, successful, failed
}

func cloneMap(input any) map[string]any {
	switch typed := input.(type) {
	case nil:
		return map[string]any{}
	case *map[string]any:
		if typed == nil || len(*typed) == 0 {
			return map[string]any{}
		}
		cloned := make(map[string]any, len(*typed))
		for key, value := range *typed {
			cloned[key] = value
		}
		return cloned
	case *controllerapi.JsonObject:
		if typed == nil || len(*typed) == 0 {
			return map[string]any{}
		}
		cloned := make(map[string]any, len(*typed))
		for key, value := range *typed {
			cloned[key] = value
		}
		return cloned
	default:
		return map[string]any{}
	}
}

func cloneStringPtr(input *string) *string {
	if input == nil {
		return nil
	}
	value := strings.TrimSpace(*input)
	if value == "" {
		return nil
	}
	return &value
}

func stringPtr(value string) *string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	trimmed := strings.TrimSpace(value)
	return &trimmed
}

func intPtr(value int) *int {
	return &value
}

func timePtr(value time.Time) *time.Time {
	return &value
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(*value)
}

func valueOrDefault(value *int, fallback int) int {
	if value == nil || *value <= 0 {
		return fallback
	}
	return *value
}

func NormalizeAdvertisedAddr(advertisedAddr string) (string, error) {
	trimmed := strings.TrimSpace(advertisedAddr)
	if trimmed == "" {
		return "", errors.New("advertised address is empty")
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "http://" + trimmed
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("parse advertised address: %w", err)
	}
	if parsed.Host == "" {
		return "", errors.New("advertised address host is empty")
	}
	return strings.TrimRight(parsed.String(), "/"), nil
}

func ExtractSourceIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(strings.TrimSpace(remoteAddr))
	if err != nil {
		return ""
	}
	return host
}

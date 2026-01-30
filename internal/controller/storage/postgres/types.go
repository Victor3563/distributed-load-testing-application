package postgres

import (
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
)

type CreateRunInput struct {
	Request     any
	RequestedBy string
	Metadata    map[string]any
}

type CreateRunResult struct {
	RunID     string
	TaskIDs   []string
	CreatedAt time.Time
}

type RunSummary struct {
	ID                string
	Status            string
	ConfigurationHash string
	TaskCount         int
	CreatedAt         time.Time
	StartedAt         *time.Time
	FinishedAt        *time.Time
}

type ListRunsOptions struct {
	Limit int
}

type RunDetails struct {
	ID                   string
	Status               string
	ConfigurationVersion string
	ConfigurationHash    *string
	ScenarioVersion      *string
	RequestedBy          *string
	ReadyTimeoutSeconds  *int
	TaskCount            int
	ExpectedNodeCount    int
	SelectedNodeCount    int
	Metadata             controllerapi.JsonObject
	ResultSummary        controllerapi.JsonObject
	Configuration        controllerapi.LoadConfigurationRequest
	CreatedAt            time.Time
	ScheduledAt          *time.Time
	StartedAt            *time.Time
	FinishedAt           *time.Time
	CancelledAt          *time.Time
	StartCommandSentAt   *time.Time
}

type RunResults struct {
	RunID              string
	Status             string
	ResultAvailable    bool
	FinalStatus        *string
	TotalRequests      *int64
	SuccessfulRequests *int64
	FailedRequests     *int64
	Summary            controllerapi.JsonObject
	Artifacts          controllerapi.JsonObject
	CompletedAt        *time.Time
	NodeResults        []NodeRunResult
}

type NodeRunResult struct {
	NodeKey            string
	DisplayName        *string
	AdvertisedAddr     *string
	FinalState         string
	TotalRequests      *int64
	SuccessfulRequests *int64
	FailedRequests     *int64
	Summary            controllerapi.JsonObject
	Artifacts          controllerapi.JsonObject
	ReportLocation     *string
	CompletedAt        *time.Time
}

type NodeHeartbeatInput struct {
	NodeKey        string
	DisplayName    string
	AdvertisedAddr string
	Status         string
	SourceIP       string
	Metadata       map[string]any
	Payload        map[string]any
	HeartbeatAt    time.Time
}

type ParticipantStateInput struct {
	RunID               string
	NodeKey             string
	DisplayName         string
	AdvertisedAddr      string
	Included            bool
	AssignmentVersion   int
	AssignedWeight      *float64
	ExclusionReason     *string
	CurrentState        string
	CurrentAttempt      int
	LastHeartbeatAt     *time.Time
	LastError           *string
	AssignmentMetadata  map[string]any
	TransitionSource    string
	TransitionReason    *string
	TransitionDetails   map[string]any
	TransitionTimestamp time.Time
}

type RunResultInput struct {
	RunID              string
	FinalStatus        string
	TotalRequests      *int64
	SuccessfulRequests *int64
	FailedRequests     *int64
	Summary            map[string]any
	Artifacts          map[string]any
	CompletedAt        *time.Time
	NodeResults        []NodeRunResultInput
}

type NodeRunResultInput struct {
	NodeKey            string
	DisplayName        string
	AdvertisedAddr     string
	FinalState         string
	TotalRequests      *int64
	SuccessfulRequests *int64
	FailedRequests     *int64
	Summary            map[string]any
	Artifacts          map[string]any
	ReportLocation     *string
	CompletedAt        *time.Time
}

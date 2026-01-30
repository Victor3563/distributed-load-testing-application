package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
)

type NotFoundError struct {
	Message string
}

func (e NotFoundError) Error() string {
	return e.Message
}

func (s *LoadConfigurationService) ListRuns(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
	if limit < 0 {
		return controllerapi.ListRunsResponse{}, ValidationError{Message: "limit must be greater than 0"}
	}
	if limit > 200 {
		return controllerapi.ListRunsResponse{}, ValidationError{Message: "limit must not exceed 200"}
	}

	runs, err := s.store.ListRuns(ctx, postgres.ListRunsOptions{Limit: limit})
	if err != nil {
		return controllerapi.ListRunsResponse{}, fmt.Errorf("list runs: %w", err)
	}

	response := controllerapi.ListRunsResponse{
		Limit: normalizeLimit(limit),
		Runs:  make([]controllerapi.RunSummary, 0, len(runs)),
	}
	for _, run := range runs {
		status, err := toRunStatus(run.Status)
		if err != nil {
			return controllerapi.ListRunsResponse{}, err
		}
		response.Runs = append(response.Runs, controllerapi.RunSummary{
			Id:                run.ID,
			Status:            status,
			ConfigurationHash: run.ConfigurationHash,
			TaskCount:         run.TaskCount,
			CreatedAt:         run.CreatedAt,
			StartedAt:         run.StartedAt,
			FinishedAt:        run.FinishedAt,
		})
	}

	return response, nil
}

func (s *LoadConfigurationService) GetRun(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
	if strings.TrimSpace(runID) == "" {
		return controllerapi.RunDetailsResponse{}, ValidationError{Message: "runId is required"}
	}

	run, err := s.store.GetRunDetails(ctx, runID)
	if err != nil {
		if errors.Is(err, postgres.ErrRunNotFound) {
			return controllerapi.RunDetailsResponse{}, NotFoundError{Message: "run not found"}
		}
		return controllerapi.RunDetailsResponse{}, fmt.Errorf("get run details: %w", err)
	}

	status, err := toRunStatus(run.Status)
	if err != nil {
		return controllerapi.RunDetailsResponse{}, err
	}

	return controllerapi.RunDetailsResponse{
		Id:                   run.ID,
		Status:               status,
		ConfigurationVersion: run.ConfigurationVersion,
		ConfigurationHash:    run.ConfigurationHash,
		ScenarioVersion:      run.ScenarioVersion,
		RequestedBy:          run.RequestedBy,
		ReadyTimeoutSeconds:  run.ReadyTimeoutSeconds,
		TaskCount:            run.TaskCount,
		ExpectedNodeCount:    run.ExpectedNodeCount,
		SelectedNodeCount:    run.SelectedNodeCount,
		Metadata:             run.Metadata,
		ResultSummary:        run.ResultSummary,
		Configuration:        run.Configuration,
		CreatedAt:            run.CreatedAt,
		ScheduledAt:          run.ScheduledAt,
		StartedAt:            run.StartedAt,
		FinishedAt:           run.FinishedAt,
		CancelledAt:          run.CancelledAt,
		StartCommandSentAt:   run.StartCommandSentAt,
	}, nil
}

func (s *LoadConfigurationService) GetRunResults(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
	if strings.TrimSpace(runID) == "" {
		return controllerapi.RunResultsResponse{}, ValidationError{Message: "runId is required"}
	}

	results, err := s.store.GetRunResults(ctx, runID)
	if err != nil {
		if errors.Is(err, postgres.ErrRunNotFound) {
			return controllerapi.RunResultsResponse{}, NotFoundError{Message: "run not found"}
		}
		return controllerapi.RunResultsResponse{}, fmt.Errorf("get run results: %w", err)
	}

	status, err := toRunStatus(results.Status)
	if err != nil {
		return controllerapi.RunResultsResponse{}, err
	}

	response := controllerapi.RunResultsResponse{
		RunId:              results.RunID,
		Status:             status,
		ResultAvailable:    results.ResultAvailable,
		TotalRequests:      results.TotalRequests,
		SuccessfulRequests: results.SuccessfulRequests,
		FailedRequests:     results.FailedRequests,
		Summary:            results.Summary,
		Artifacts:          results.Artifacts,
		CompletedAt:        results.CompletedAt,
		NodeResults:        make([]controllerapi.NodeRunResult, 0, len(results.NodeResults)),
	}

	if results.FinalStatus != nil {
		finalStatus, err := toRunStatus(*results.FinalStatus)
		if err != nil {
			return controllerapi.RunResultsResponse{}, err
		}
		response.FinalStatus = &finalStatus
	}

	for _, nodeResult := range results.NodeResults {
		finalState, err := toNodeState(nodeResult.FinalState)
		if err != nil {
			return controllerapi.RunResultsResponse{}, err
		}
		response.NodeResults = append(response.NodeResults, controllerapi.NodeRunResult{
			NodeKey:            nodeResult.NodeKey,
			DisplayName:        nodeResult.DisplayName,
			AdvertisedAddr:     nodeResult.AdvertisedAddr,
			FinalState:         finalState,
			TotalRequests:      nodeResult.TotalRequests,
			SuccessfulRequests: nodeResult.SuccessfulRequests,
			FailedRequests:     nodeResult.FailedRequests,
			Summary:            nodeResult.Summary,
			Artifacts:          nodeResult.Artifacts,
			ReportLocation:     nodeResult.ReportLocation,
			CompletedAt:        nodeResult.CompletedAt,
		})
	}

	return response, nil
}

func normalizeLimit(limit int) int {
	if limit <= 0 {
		return 50
	}
	return limit
}

func toRunStatus(status string) (controllerapi.RunStatus, error) {
	value := controllerapi.RunStatus(status)
	if !value.Valid() {
		return "", fmt.Errorf("unsupported run status %q", status)
	}
	return value, nil
}

func toNodeState(state string) (controllerapi.NodeState, error) {
	value := controllerapi.NodeState(state)
	if !value.Valid() {
		return "", fmt.Errorf("unsupported node state %q", state)
	}
	return value, nil
}

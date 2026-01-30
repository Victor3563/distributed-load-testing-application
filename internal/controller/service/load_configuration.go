package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
)

type LoadConfigurationStore interface {
	CreateRun(ctx context.Context, input postgres.CreateRunInput) (postgres.CreateRunResult, error)
	ListRuns(ctx context.Context, options postgres.ListRunsOptions) ([]postgres.RunSummary, error)
	GetRunDetails(ctx context.Context, runID string) (postgres.RunDetails, error)
	GetRunResults(ctx context.Context, runID string) (postgres.RunResults, error)
}

type LoadConfigurationService struct {
	store LoadConfigurationStore
}

type ValidationError struct {
	Message string
}

func (e ValidationError) Error() string {
	return e.Message
}

func NewLoadConfigurationService(store LoadConfigurationStore) *LoadConfigurationService {
	return &LoadConfigurationService{store: store}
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

	return controllerapi.LoadConfigurationResponse{
		RunId: result.RunID,
		Tasks: result.TaskIDs,
	}, result.RunID, nil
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

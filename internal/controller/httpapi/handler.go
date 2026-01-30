package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/service"
)

type LoadConfigurationService interface {
	LoadConfiguration(
		ctx context.Context,
		req controllerapi.LoadConfigurationRequest,
		requestedBy string,
	) (controllerapi.LoadConfigurationResponse, string, error)
	ListRuns(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error)
	GetRun(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error)
	GetRunResults(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error)
}

type Handler struct {
	loadConfigurationService LoadConfigurationService
}

func NewHandler(loadConfigurationService LoadConfigurationService) *Handler {
	return &Handler{loadConfigurationService: loadConfigurationService}
}

func (h *Handler) LoadConfiguration(w http.ResponseWriter, r *http.Request, params controllerapi.LoadConfigurationParams) {
	defer r.Body.Close()

	var req controllerapi.LoadConfigurationRequest
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "invalid request body: "+err.Error())
		return
	}

	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_request", "request body must contain a single JSON object")
		return
	}

	response, runID, err := h.loadConfigurationService.LoadConfiguration(
		r.Context(),
		req,
		headerValue(params.XActor),
	)
	if err != nil {
		handleServiceError(w, err, "failed to persist load configuration")
		return
	}

	w.Header().Set("X-Run-Id", runID)
	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) ListRuns(w http.ResponseWriter, r *http.Request, params controllerapi.ListRunsParams) {
	limit := 0
	if params.Limit != nil {
		limit = int(*params.Limit)
	}

	response, err := h.loadConfigurationService.ListRuns(r.Context(), limit)
	if err != nil {
		handleServiceError(w, err, "failed to list runs")
		return
	}

	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) GetRun(w http.ResponseWriter, r *http.Request, runID controllerapi.RunIdPath) {
	response, err := h.loadConfigurationService.GetRun(r.Context(), string(runID))
	if err != nil {
		handleServiceError(w, err, "failed to get run")
		return
	}

	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) GetRunResults(w http.ResponseWriter, r *http.Request, runID controllerapi.RunIdPath) {
	response, err := h.loadConfigurationService.GetRunResults(r.Context(), string(runID))
	if err != nil {
		handleServiceError(w, err, "failed to get run results")
		return
	}

	writeJSON(w, http.StatusOK, response)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(controllerapi.ErrorResponse{
		Code:    code,
		Message: message,
	})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("encode json response: %v", err)
	}
}

func handleServiceError(w http.ResponseWriter, err error, internalMessage string) {
	var validationErr service.ValidationError
	if errors.As(err, &validationErr) {
		writeError(w, http.StatusBadRequest, "validation_error", validationErr.Error())
		return
	}

	var notFoundErr service.NotFoundError
	if errors.As(err, &notFoundErr) {
		writeError(w, http.StatusNotFound, "not_found", notFoundErr.Error())
		return
	}

	log.Printf("%s: %v", internalMessage, err)
	writeError(w, http.StatusInternalServerError, "internal_error", internalMessage)
}

func headerValue(value *controllerapi.ActorHeader) string {
	if value == nil {
		return ""
	}
	return string(*value)
}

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
}

type Handler struct {
	loadConfigurationService LoadConfigurationService
}

func NewHandler(loadConfigurationService LoadConfigurationService) *Handler {
	return &Handler{loadConfigurationService: loadConfigurationService}
}

func (h *Handler) LoadConfiguration(w http.ResponseWriter, r *http.Request) {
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
		r.Header.Get("X-Actor"),
	)
	if err != nil {
		var validationErr service.ValidationError
		if errors.As(err, &validationErr) {
			writeError(w, http.StatusBadRequest, "validation_error", validationErr.Error())
			return
		}

		log.Printf("load configuration failed: %v", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "failed to persist load configuration")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Run-Id", runID)
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Printf("encode load configuration response: %v", err)
	}
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_ = json.NewEncoder(w).Encode(controllerapi.ErrorResponse{
		Code:    code,
		Message: message,
	})
}

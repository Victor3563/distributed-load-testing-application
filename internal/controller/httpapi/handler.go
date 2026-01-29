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

type ControllerService interface {
	LoadConfiguration(
		ctx context.Context,
		req controllerapi.LoadConfigurationRequest,
		requestedBy string,
	) (controllerapi.LoadConfigurationResponse, string, error)
	RegisterNodeHeartbeat(ctx context.Context, nodeID string, req controllerapi.HeartbeatUpdate, sourceIP string) error
	UpdateNodeStatus(ctx context.Context, nodeID string, req controllerapi.StatusUpdate) error
	StartRun(ctx context.Context, runID string) (controllerapi.StartRunResponse, error)
}

type Handler struct {
	controllerService ControllerService
}

func NewHandler(controllerService ControllerService) *Handler {
	return &Handler{controllerService: controllerService}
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

	response, runID, err := h.controllerService.LoadConfiguration(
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

func (h *Handler) RegisterNodeHeartbeat(w http.ResponseWriter, r *http.Request, nodeID string) {
	defer r.Body.Close()

	var req controllerapi.HeartbeatUpdate
	if err := decodeSingleJSONObject(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	if err := h.controllerService.RegisterNodeHeartbeat(
		r.Context(),
		nodeID,
		req,
		service.ExtractSourceIP(r.RemoteAddr),
	); err != nil {
		writeServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, controllerapi.AckResponse{Acknowledged: true})
}

func (h *Handler) UpdateNodeStatus(w http.ResponseWriter, r *http.Request, nodeID string) {
	defer r.Body.Close()

	var req controllerapi.StatusUpdate
	if err := decodeSingleJSONObject(r, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	if err := h.controllerService.UpdateNodeStatus(r.Context(), nodeID, req); err != nil {
		writeServiceError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, controllerapi.AckResponse{Acknowledged: true})
}

func (h *Handler) StartRun(w http.ResponseWriter, r *http.Request, runID string) {
	response, err := h.controllerService.StartRun(r.Context(), runID)
	if err != nil {
		writeServiceError(w, err)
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

func decodeSingleJSONObject(r *http.Request, target any) error {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(target); err != nil {
		return errors.New("invalid request body: " + err.Error())
	}

	var extra json.RawMessage
	if err := decoder.Decode(&extra); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}

	return nil
}

func writeServiceError(w http.ResponseWriter, err error) {
	var validationErr service.ValidationError
	if errors.As(err, &validationErr) {
		writeError(w, http.StatusBadRequest, "validation_error", validationErr.Error())
		return
	}

	var conflictErr service.ConflictError
	if errors.As(err, &conflictErr) {
		writeError(w, http.StatusConflict, "conflict", conflictErr.Error())
		return
	}

	log.Printf("request failed: %v", err)
	writeError(w, http.StatusInternalServerError, "internal_error", "request failed")
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Printf("encode json response: %v", err)
	}
}

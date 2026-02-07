package loadnode

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server exposes the load-node HTTP API used by the controller
// to issue start commands and query node status / metrics.
type Server struct {
	node       *Node
	httpServer *http.Server
	apiKey     string
}

func NewServer(node *Node, addr, apiKey string) *Server {
	s := &Server{
		node:   node,
		apiKey: strings.TrimSpace(apiKey),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v1/node/start", s.handleStart)
	mux.HandleFunc("GET /api/v1/node/status", s.handleStatus)
	mux.HandleFunc("GET /api/v1/node/metrics", s.handleMetrics)

	rootMux := http.NewServeMux()
	rootMux.Handle("/metrics", promhttp.HandlerFor(node.PrometheusMetrics().Registry(), promhttp.HandlerOpts{}))
	rootMux.Handle("/", s.withAPIKey(mux))

	s.httpServer = &http.Server{
		Addr:    addr,
		Handler: rootMux,
	}
	return s
}

func (s *Server) ListenAndServe() error {
	return s.httpServer.ListenAndServe()
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

// --- handlers ---

type startRequest struct {
	RunID string `json:"runId"`
}

type startResponse struct {
	Status string `json:"status"`
}

type errorBody struct {
	Error string `json:"error"`
}

type statusResponse struct {
	State     State  `json:"state"`
	RunID     string `json:"runId,omitempty"`
	LastError string `json:"lastError,omitempty"`
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	var req startRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "invalid request body"})
		return
	}

	snap := s.node.StateMachine().Snapshot()
	if snap.RunID != "" && req.RunID != snap.RunID {
		writeJSON(w, http.StatusConflict, errorBody{
			Error: fmt.Sprintf("node is assigned to run %q, not %q", snap.RunID, req.RunID),
		})
		return
	}

	if err := s.node.StartTest(); err != nil {
		writeJSON(w, http.StatusConflict, errorBody{Error: err.Error()})
		return
	}

	writeJSON(w, http.StatusOK, startResponse{Status: string(StateRunning)})
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	snap := s.node.StateMachine().Snapshot()
	writeJSON(w, http.StatusOK, statusResponse{
		State:     snap.State,
		RunID:     snap.RunID,
		LastError: snap.LastError,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.node.GeneratorMetrics())
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) withAPIKey(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.apiKey != "" && r.Header.Get("X-API-Key") != s.apiKey {
			writeJSON(w, http.StatusUnauthorized, errorBody{Error: "invalid api key"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

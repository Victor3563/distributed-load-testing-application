package loadnode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// StatusNotifier sends state-transition notifications to the controller.
type StatusNotifier interface {
	NotifyStatus(ctx context.Context, nodeID, runID string, status State, errMsg string) error
}

type HeartbeatNotifier interface {
	NotifyHeartbeat(ctx context.Context, nodeID string, payload HeartbeatPayload) error
}

type HeartbeatPayload struct {
	DisplayName    string
	AdvertisedAddr string
	Status         State
	RunID          string
	LastError      string
	Metadata       map[string]any
	Payload        map[string]any
	Timestamp      time.Time
}

// HTTPControllerClient implements controller callbacks by POSTing to the controller API.
type HTTPControllerClient struct {
	controllerURL string
	apiKey        string
	client        *http.Client
}

func NewHTTPControllerClient(controllerURL, apiKey string) *HTTPControllerClient {
	return &HTTPControllerClient{
		controllerURL: controllerURL,
		apiKey:        apiKey,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

type statusPayload struct {
	RunID     string `json:"runId"`
	Status    State  `json:"status"`
	Error     string `json:"error,omitempty"`
	Timestamp string `json:"timestamp"`
}

func (n *HTTPControllerClient) NotifyStatus(ctx context.Context, nodeID, runID string, status State, errMsg string) error {
	payload := statusPayload{
		RunID:     runID,
		Status:    status,
		Error:     errMsg,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal status payload: %w", err)
	}

	url := fmt.Sprintf("%s/api/v1/controller/nodes/%s/status", n.controllerURL, nodeID)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build status request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	n.setAuth(req)

	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("send status notification: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("controller returned status %d", resp.StatusCode)
	}
	return nil
}

type heartbeatPayload struct {
	DisplayName    string         `json:"displayName,omitempty"`
	AdvertisedAddr string         `json:"advertisedAddr,omitempty"`
	Status         State          `json:"status"`
	RunID          string         `json:"runId,omitempty"`
	LastError      string         `json:"lastError,omitempty"`
	Metadata       map[string]any `json:"metadata,omitempty"`
	Payload        map[string]any `json:"payload,omitempty"`
	Timestamp      string         `json:"timestamp"`
}

func (n *HTTPControllerClient) NotifyHeartbeat(ctx context.Context, nodeID string, payload HeartbeatPayload) error {
	body, err := json.Marshal(heartbeatPayload{
		DisplayName:    payload.DisplayName,
		AdvertisedAddr: payload.AdvertisedAddr,
		Status:         payload.Status,
		RunID:          payload.RunID,
		LastError:      payload.LastError,
		Metadata:       payload.Metadata,
		Payload:        payload.Payload,
		Timestamp:      payload.Timestamp.UTC().Format(time.RFC3339),
	})
	if err != nil {
		return fmt.Errorf("marshal heartbeat payload: %w", err)
	}

	url := fmt.Sprintf("%s/api/v1/controller/nodes/%s/heartbeat", n.controllerURL, nodeID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build heartbeat request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	n.setAuth(req)

	resp, err := n.client.Do(req)
	if err != nil {
		return fmt.Errorf("send heartbeat notification: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("controller returned heartbeat status %d", resp.StatusCode)
	}
	return nil
}

func (n *HTTPControllerClient) setAuth(req *http.Request) {
	if n.apiKey != "" {
		req.Header.Set("X-API-Key", n.apiKey)
	}
}

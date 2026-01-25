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

// HTTPStatusNotifier implements StatusNotifier by POSTing to the controller API.
type HTTPStatusNotifier struct {
	controllerURL string
	client        *http.Client
}

func NewHTTPStatusNotifier(controllerURL string) *HTTPStatusNotifier {
	return &HTTPStatusNotifier{
		controllerURL: controllerURL,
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

func (n *HTTPStatusNotifier) NotifyStatus(ctx context.Context, nodeID, runID string, status State, errMsg string) error {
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

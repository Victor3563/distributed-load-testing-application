package nodeclient

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/service"
)

type Client struct {
	httpClient *http.Client
	apiKey     string
}

type Config struct {
	APIKey  string
	Timeout time.Duration
}

func New(cfg Config) *Client {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	return &Client{
		httpClient: &http.Client{Timeout: timeout},
		apiKey:     strings.TrimSpace(cfg.APIKey),
	}
}

func (c *Client) GetStatus(ctx context.Context, advertisedAddr string) (service.NodeStatus, error) {
	endpoint, err := buildNodeURL(advertisedAddr, "/api/v1/node/status")
	if err != nil {
		return service.NodeStatus{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return service.NodeStatus{}, fmt.Errorf("build status request: %w", err)
	}
	c.setAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return service.NodeStatus{}, fmt.Errorf("send status request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return service.NodeStatus{}, fmt.Errorf("node status endpoint returned %d", resp.StatusCode)
	}

	var payload struct {
		State     string `json:"state"`
		RunID     string `json:"runId"`
		LastError string `json:"lastError"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return service.NodeStatus{}, fmt.Errorf("decode node status: %w", err)
	}

	return service.NodeStatus{
		State:     payload.State,
		RunID:     payload.RunID,
		LastError: payload.LastError,
	}, nil
}

func (c *Client) StartRun(ctx context.Context, advertisedAddr, runID string) error {
	endpoint, err := buildNodeURL(advertisedAddr, "/api/v1/node/start")
	if err != nil {
		return err
	}

	body, err := json.Marshal(map[string]string{"runId": runID})
	if err != nil {
		return fmt.Errorf("marshal start request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build start request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	c.setAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("send start request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("node start endpoint returned %d", resp.StatusCode)
	}

	return nil
}

func (c *Client) GetMetrics(ctx context.Context, advertisedAddr string) (service.NodeMetrics, error) {
	endpoint, err := buildNodeURL(advertisedAddr, "/api/v1/node/metrics")
	if err != nil {
		return service.NodeMetrics{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return service.NodeMetrics{}, fmt.Errorf("build metrics request: %w", err)
	}
	c.setAuth(req)

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return service.NodeMetrics{}, fmt.Errorf("send metrics request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return service.NodeMetrics{}, fmt.Errorf("node metrics endpoint returned %d", resp.StatusCode)
	}

	var payload struct {
		TotalRequests int64          `json:"totalRequests"`
		TotalErrors   int64          `json:"totalErrors"`
		StatusCodes   map[string]int64 `json:"statusCodes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return service.NodeMetrics{}, fmt.Errorf("decode node metrics: %w", err)
	}

	statusCodes := make(map[int]int64, len(payload.StatusCodes))
	for key, value := range payload.StatusCodes {
		var statusCode int
		if _, err := fmt.Sscanf(key, "%d", &statusCode); err != nil {
			continue
		}
		statusCodes[statusCode] = value
	}

	return service.NodeMetrics{
		TotalRequests: payload.TotalRequests,
		TotalErrors:   payload.TotalErrors,
		StatusCodes:   statusCodes,
	}, nil
}

func (c *Client) setAuth(req *http.Request) {
	if c.apiKey != "" {
		req.Header.Set("X-API-Key", c.apiKey)
	}
}

func buildNodeURL(advertisedAddr, path string) (string, error) {
	baseURL, err := service.NormalizeAdvertisedAddr(advertisedAddr)
	if err != nil {
		return "", err
	}
	return baseURL + path, nil
}

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
)

type Client struct {
	BaseURL    string
	APIKey     string
	Actor      string
	HTTPClient *http.Client
}

type RunSubmissionResult struct {
	RunID   string   `json:"runId"`
	TaskIDs []string `json:"taskIds"`
}

func (c Client) SubmitLoadConfiguration(ctx context.Context, cfg LoadConfiguration) (RunSubmissionResult, error) {
	requestBody, err := cfg.ToAPIRequest()
	if err != nil {
		return RunSubmissionResult{}, err
	}

	resp, responseBody, err := c.doJSON(ctx, http.MethodPost, "/api/v1/controller/load-configuration", requestBody)
	if err != nil {
		return RunSubmissionResult{}, err
	}

	if resp.StatusCode != http.StatusOK {
		return RunSubmissionResult{}, decodeControllerError(resp.StatusCode, responseBody)
	}

	var response controllerapi.LoadConfigurationResponse
	if err := json.Unmarshal(responseBody, &response); err != nil {
		return RunSubmissionResult{}, fmt.Errorf("decode controller response: %w", err)
	}

	runID := strings.TrimSpace(response.RunId)
	if runID == "" {
		runID = strings.TrimSpace(resp.Header.Get("X-Run-Id"))
	}
	if runID == "" {
		return RunSubmissionResult{}, fmt.Errorf("controller response does not contain runId")
	}

	return RunSubmissionResult{
		RunID:   runID,
		TaskIDs: response.Tasks,
	}, nil
}

func (c Client) ListRuns(ctx context.Context, limit int) (controllerapi.ListRunsResponse, error) {
	path := "/api/v1/controller/runs"
	if limit > 0 {
		path = fmt.Sprintf("%s?limit=%d", path, limit)
	}

	resp, responseBody, err := c.doJSON(ctx, http.MethodGet, path, nil)
	if err != nil {
		return controllerapi.ListRunsResponse{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return controllerapi.ListRunsResponse{}, decodeControllerError(resp.StatusCode, responseBody)
	}

	var response controllerapi.ListRunsResponse
	if err := json.Unmarshal(responseBody, &response); err != nil {
		return controllerapi.ListRunsResponse{}, fmt.Errorf("decode controller response: %w", err)
	}
	return response, nil
}

func (c Client) GetRun(ctx context.Context, runID string) (controllerapi.RunDetailsResponse, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return controllerapi.RunDetailsResponse{}, fmt.Errorf("run id is required")
	}

	resp, responseBody, err := c.doJSON(ctx, http.MethodGet, "/api/v1/controller/runs/"+runID, nil)
	if err != nil {
		return controllerapi.RunDetailsResponse{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return controllerapi.RunDetailsResponse{}, decodeControllerError(resp.StatusCode, responseBody)
	}

	var response controllerapi.RunDetailsResponse
	if err := json.Unmarshal(responseBody, &response); err != nil {
		return controllerapi.RunDetailsResponse{}, fmt.Errorf("decode controller response: %w", err)
	}
	return response, nil
}

func (c Client) GetRunResults(ctx context.Context, runID string) (controllerapi.RunResultsResponse, error) {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return controllerapi.RunResultsResponse{}, fmt.Errorf("run id is required")
	}

	resp, responseBody, err := c.doJSON(ctx, http.MethodGet, "/api/v1/controller/runs/"+runID+"/results", nil)
	if err != nil {
		return controllerapi.RunResultsResponse{}, err
	}
	if resp.StatusCode != http.StatusOK {
		return controllerapi.RunResultsResponse{}, decodeControllerError(resp.StatusCode, responseBody)
	}

	var response controllerapi.RunResultsResponse
	if err := json.Unmarshal(responseBody, &response); err != nil {
		return controllerapi.RunResultsResponse{}, fmt.Errorf("decode controller response: %w", err)
	}
	return response, nil
}

func (c Client) doJSON(ctx context.Context, method, path string, payload any) (*http.Response, []byte, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(c.BaseURL), "/")
	if baseURL == "" {
		return nil, nil, fmt.Errorf("controller base URL is required")
	}

	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, nil, fmt.Errorf("marshal controller request: %w", err)
		}
		body = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, baseURL+path, body)
	if err != nil {
		return nil, nil, fmt.Errorf("build controller request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if strings.TrimSpace(c.APIKey) != "" {
		req.Header.Set("X-API-Key", c.APIKey)
	}
	if strings.TrimSpace(c.Actor) != "" {
		req.Header.Set("X-Actor", c.Actor)
	}

	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = http.DefaultClient
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, nil, fmt.Errorf("send controller request: %w", err)
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, fmt.Errorf("read controller response: %w", err)
	}

	return resp, responseBody, nil
}

func decodeControllerError(statusCode int, responseBody []byte) error {
	var apiErr controllerapi.ErrorResponse
	if err := json.Unmarshal(responseBody, &apiErr); err == nil && apiErr.Message != "" {
		if apiErr.Code != "" {
			return fmt.Errorf("controller returned %d (%s): %s", statusCode, apiErr.Code, apiErr.Message)
		}
		return fmt.Errorf("controller returned %d: %s", statusCode, apiErr.Message)
	}

	message := strings.TrimSpace(string(responseBody))
	if message == "" {
		message = http.StatusText(statusCode)
	}

	return fmt.Errorf("controller returned %d: %s", statusCode, message)
}

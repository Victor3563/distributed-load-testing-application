package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/cli"
)

const (
	defaultControllerURL = "http://localhost:8080"
	defaultActor         = "cli"
	defaultTimeout       = 30 * time.Second
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		printRootUsage(os.Stdout)
		return nil
	}

	switch args[0] {
	case "run":
		return runSubmit(args[1:])
	case "validate":
		return runValidate(args[1:])
	case "runs":
		return runRuns(args[1:])
	case "-h", "--help", "help":
		printRootUsage(os.Stdout)
		return nil
	default:
		printRootUsage(os.Stderr)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func runSubmit(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	configPath := fs.String("file", "", "Path to YAML load configuration")
	controllerURL := fs.String("controller-url", env("CONTROLLER_URL", defaultControllerURL), "Controller base URL")
	apiKey := fs.String("api-key", env("CONTROLLER_API_KEY", ""), "Controller API key")
	actor := fs.String("actor", env("CONTROLLER_ACTOR", defaultActor), "Actor name sent in X-Actor")
	timeout := fs.Duration("timeout", defaultTimeout, "HTTP request timeout")
	output := fs.String("output", "text", "Output format: text or json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := loadConfiguration(*configPath)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	client := cli.Client{
		BaseURL:    *controllerURL,
		APIKey:     *apiKey,
		Actor:      *actor,
		HTTPClient: &http.Client{Timeout: *timeout},
	}

	result, err := client.SubmitLoadConfiguration(ctx, cfg)
	if err != nil {
		return err
	}

	return printRunResult(*output, *controllerURL, result)
}

func runValidate(args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	configPath := fs.String("file", "", "Path to YAML load configuration")
	output := fs.String("output", "text", "Output format: text or json")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := loadConfiguration(*configPath)
	if err != nil {
		return err
	}

	return printValidationResult(*output, cfg)
}

func runRuns(args []string) error {
	if len(args) == 0 {
		printRunsUsage(os.Stdout)
		return nil
	}

	switch args[0] {
	case "list":
		return runRunsList(args[1:])
	case "get":
		return runRunsGet(args[1:])
	case "results":
		return runRunsResults(args[1:])
	case "-h", "--help", "help":
		printRunsUsage(os.Stdout)
		return nil
	default:
		printRunsUsage(os.Stderr)
		return fmt.Errorf("unknown runs subcommand %q", args[0])
	}
}

func runRunsList(args []string) error {
	fs := flag.NewFlagSet("runs list", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	controllerURL := fs.String("controller-url", env("CONTROLLER_URL", defaultControllerURL), "Controller base URL")
	apiKey := fs.String("api-key", env("CONTROLLER_API_KEY", ""), "Controller API key")
	actor := fs.String("actor", env("CONTROLLER_ACTOR", defaultActor), "Actor name sent in X-Actor")
	timeout := fs.Duration("timeout", defaultTimeout, "HTTP request timeout")
	output := fs.String("output", "text", "Output format: text or json")
	limit := fs.Int("limit", 50, "Maximum number of runs to return")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	client := newClient(*controllerURL, *apiKey, *actor, *timeout)
	result, err := client.ListRuns(ctx, *limit)
	if err != nil {
		return err
	}

	return printRunsListResult(*output, result)
}

func runRunsGet(args []string) error {
	fs := flag.NewFlagSet("runs get", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	controllerURL := fs.String("controller-url", env("CONTROLLER_URL", defaultControllerURL), "Controller base URL")
	apiKey := fs.String("api-key", env("CONTROLLER_API_KEY", ""), "Controller API key")
	actor := fs.String("actor", env("CONTROLLER_ACTOR", defaultActor), "Actor name sent in X-Actor")
	timeout := fs.Duration("timeout", defaultTimeout, "HTTP request timeout")
	output := fs.String("output", "text", "Output format: text or json")
	runID := fs.String("run-id", "", "Run identifier")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*runID) == "" {
		return fmt.Errorf("flag --run-id is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	client := newClient(*controllerURL, *apiKey, *actor, *timeout)
	result, err := client.GetRun(ctx, *runID)
	if err != nil {
		return err
	}

	return printRunDetailsResult(*output, result)
}

func runRunsResults(args []string) error {
	fs := flag.NewFlagSet("runs results", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	controllerURL := fs.String("controller-url", env("CONTROLLER_URL", defaultControllerURL), "Controller base URL")
	apiKey := fs.String("api-key", env("CONTROLLER_API_KEY", ""), "Controller API key")
	actor := fs.String("actor", env("CONTROLLER_ACTOR", defaultActor), "Actor name sent in X-Actor")
	timeout := fs.Duration("timeout", defaultTimeout, "HTTP request timeout")
	output := fs.String("output", "text", "Output format: text or json")
	runID := fs.String("run-id", "", "Run identifier")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*runID) == "" {
		return fmt.Errorf("flag --run-id is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	client := newClient(*controllerURL, *apiKey, *actor, *timeout)
	result, err := client.GetRunResults(ctx, *runID)
	if err != nil {
		return err
	}

	return printRunResultsResult(*output, result)
}

func loadConfiguration(path string) (cli.LoadConfiguration, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return cli.LoadConfiguration{}, fmt.Errorf("flag --file is required")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return cli.LoadConfiguration{}, fmt.Errorf("read configuration file: %w", err)
	}

	cfg, err := cli.ParseLoadConfigurationYAML(data)
	if err != nil {
		return cli.LoadConfiguration{}, err
	}

	if err := cfg.Validate(); err != nil {
		return cli.LoadConfiguration{}, err
	}

	return cfg, nil
}

func printValidationResult(output string, cfg cli.LoadConfiguration) error {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "text":
		methodCount := 0
		for _, task := range cfg.Tasks {
			methodCount += len(task.Methods)
		}
		fmt.Printf("configuration is valid\n")
		fmt.Printf("tasks: %d\n", len(cfg.Tasks))
		fmt.Printf("methods: %d\n", methodCount)
		return nil
	case "json":
		result := struct {
			Valid       bool `json:"valid"`
			TaskCount   int  `json:"taskCount"`
			MethodCount int  `json:"methodCount"`
		}{
			Valid:     true,
			TaskCount: len(cfg.Tasks),
		}
		for _, task := range cfg.Tasks {
			result.MethodCount += len(task.Methods)
		}
		return json.NewEncoder(os.Stdout).Encode(result)
	default:
		return fmt.Errorf("unsupported output format %q", output)
	}
}

func printRunResult(output, controllerURL string, result cli.RunSubmissionResult) error {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "text":
		fmt.Printf("submitted to %s\n", strings.TrimRight(controllerURL, "/"))
		fmt.Printf("run id: %s\n", result.RunID)
		if len(result.TaskIDs) > 0 {
			fmt.Printf("task ids: %s\n", strings.Join(result.TaskIDs, ", "))
		}
		return nil
	case "json":
		payload := struct {
			ControllerURL string   `json:"controllerUrl"`
			RunID         string   `json:"runId"`
			TaskIDs       []string `json:"taskIds"`
		}{
			ControllerURL: strings.TrimRight(controllerURL, "/"),
			RunID:         result.RunID,
			TaskIDs:       result.TaskIDs,
		}
		return json.NewEncoder(os.Stdout).Encode(payload)
	default:
		return fmt.Errorf("unsupported output format %q", output)
	}
}

func printRunsListResult(output string, result controllerapi.ListRunsResponse) error {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "text":
		fmt.Printf("runs: %d\n", len(result.Runs))
		fmt.Printf("limit: %d\n", result.Limit)
		for _, run := range result.Runs {
			fmt.Printf("%s status=%s tasks=%d created=%s\n", run.Id, run.Status, run.TaskCount, run.CreatedAt.Format(time.RFC3339))
		}
		return nil
	case "json":
		return json.NewEncoder(os.Stdout).Encode(result)
	default:
		return fmt.Errorf("unsupported output format %q", output)
	}
}

func printRunDetailsResult(output string, result controllerapi.RunDetailsResponse) error {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "text":
		fmt.Printf("run id: %s\n", result.Id)
		fmt.Printf("status: %s\n", result.Status)
		fmt.Printf("tasks: %d\n", result.TaskCount)
		fmt.Printf("configuration version: %s\n", result.ConfigurationVersion)
		fmt.Printf("created at: %s\n", result.CreatedAt.Format(time.RFC3339))
		if result.RequestedBy != nil {
			fmt.Printf("requested by: %s\n", *result.RequestedBy)
		}
		if result.ConfigurationHash != nil && strings.TrimSpace(*result.ConfigurationHash) != "" {
			fmt.Printf("configuration hash: %s\n", *result.ConfigurationHash)
		}
		fmt.Printf("expected nodes: %d\n", result.ExpectedNodeCount)
		fmt.Printf("selected nodes: %d\n", result.SelectedNodeCount)
		for index, task := range result.Configuration.Tasks {
			fmt.Printf("task[%d]: %s %s (%d methods)\n", index, task.Name, task.Url, len(task.Methods))
		}
		return nil
	case "json":
		return json.NewEncoder(os.Stdout).Encode(result)
	default:
		return fmt.Errorf("unsupported output format %q", output)
	}
}

func printRunResultsResult(output string, result controllerapi.RunResultsResponse) error {
	switch strings.ToLower(strings.TrimSpace(output)) {
	case "text":
		fmt.Printf("run id: %s\n", result.RunId)
		fmt.Printf("status: %s\n", result.Status)
		fmt.Printf("result available: %t\n", result.ResultAvailable)
		if !result.ResultAvailable {
			return nil
		}
		if result.FinalStatus != nil {
			fmt.Printf("final status: %s\n", *result.FinalStatus)
		}
		if result.TotalRequests != nil {
			fmt.Printf("total requests: %d\n", *result.TotalRequests)
		}
		if result.SuccessfulRequests != nil {
			fmt.Printf("successful requests: %d\n", *result.SuccessfulRequests)
		}
		if result.FailedRequests != nil {
			fmt.Printf("failed requests: %d\n", *result.FailedRequests)
		}
		if result.CompletedAt != nil {
			fmt.Printf("completed at: %s\n", result.CompletedAt.Format(time.RFC3339))
		}
		fmt.Printf("node results: %d\n", len(result.NodeResults))
		for _, nodeResult := range result.NodeResults {
			fmt.Printf("%s state=%s total=%s\n", nodeResult.NodeKey, nodeResult.FinalState, int64Text(nodeResult.TotalRequests))
		}
		return nil
	case "json":
		return json.NewEncoder(os.Stdout).Encode(result)
	default:
		return fmt.Errorf("unsupported output format %q", output)
	}
}

func printRootUsage(out *os.File) {
	fmt.Fprintln(out, "Distributed load testing CLI")
	fmt.Fprintln(out)
	fmt.Fprintln(out, "Usage:")
	fmt.Fprintln(out, "  cli validate --file path/to/config.yaml [--output text|json]")
	fmt.Fprintln(out, "  cli run --file path/to/config.yaml [--controller-url URL] [--api-key KEY] [--actor NAME] [--timeout 30s] [--output text|json]")
	fmt.Fprintln(out, "  cli runs list [--limit N] [--controller-url URL] [--api-key KEY] [--timeout 30s] [--output text|json]")
	fmt.Fprintln(out, "  cli runs get --run-id ID [--controller-url URL] [--api-key KEY] [--timeout 30s] [--output text|json]")
	fmt.Fprintln(out, "  cli runs results --run-id ID [--controller-url URL] [--api-key KEY] [--timeout 30s] [--output text|json]")
}

func printRunsUsage(out *os.File) {
	fmt.Fprintln(out, "Usage:")
	fmt.Fprintln(out, "  cli runs list [--limit N] [--controller-url URL] [--api-key KEY] [--timeout 30s] [--output text|json]")
	fmt.Fprintln(out, "  cli runs get --run-id ID [--controller-url URL] [--api-key KEY] [--timeout 30s] [--output text|json]")
	fmt.Fprintln(out, "  cli runs results --run-id ID [--controller-url URL] [--api-key KEY] [--timeout 30s] [--output text|json]")
}

func env(key, fallback string) string {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	return value
}

func newClient(controllerURL, apiKey, actor string, timeout time.Duration) cli.Client {
	return cli.Client{
		BaseURL:    controllerURL,
		APIKey:     apiKey,
		Actor:      actor,
		HTTPClient: &http.Client{Timeout: timeout},
	}
}

func int64Text(value *int64) string {
	if value == nil {
		return "n/a"
	}
	return strconv.FormatInt(*value, 10)
}

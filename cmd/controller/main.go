package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	controllerapi "github.com/FoggGhostt/distributed-load-testing-application/gen/openapi/controller"
	controllerkafka "github.com/FoggGhostt/distributed-load-testing-application/internal/controller/kafka"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/httpapi"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/nodeclient"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/service"
	"github.com/FoggGhostt/distributed-load-testing-application/internal/controller/storage/postgres"
)

func main() {
	logger := log.New(os.Stdout, "controller ", log.LstdFlags|log.Lmicroseconds)

	httpAddr := env("HTTP_ADDR", ":8080")
	databaseURL := env("DATABASE_URL", "postgres://controller:controller@localhost:5432/controller?sslmode=disable")
	apiKey := os.Getenv("CONTROLLER_API_KEY")
	nodeAPIKey := os.Getenv("NODE_API_KEY")
	kafkaTopic := env("CONTROLLER_KAFKA_TOPIC", "loadnode.assignments")
	kafkaBrokers := splitCSV(env("CONTROLLER_KAFKA_BROKERS", "localhost:9094"))

	startupCtx, startupCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer startupCancel()

	repository, err := postgres.New(startupCtx, databaseURL)
	if err != nil {
		logger.Fatalf("connect postgres: %v", err)
	}
	defer repository.Close()

	assignmentProducer, err := controllerkafka.NewAssignmentProducer(controllerkafka.Config{
		Brokers: kafkaBrokers,
		Topic:   kafkaTopic,
	})
	if err != nil {
		logger.Fatalf("create assignment producer: %v", err)
	}
	defer assignmentProducer.Close()

	nodeHTTPClient := nodeclient.New(nodeclient.Config{
		APIKey:  nodeAPIKey,
		Timeout: 10 * time.Second,
	})

	controllerHandler := httpapi.NewHandler(
		service.NewLoadConfigurationService(service.Config{
			Store:               repository,
			Publisher:           assignmentProducer,
			NodeClient:          nodeHTTPClient,
			ReadyTimeoutSeconds: 30,
			HeartbeatFreshness:  15 * time.Second,
		}),
	)

	rootMux := http.NewServeMux()
	rootMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := repository.Ping(ctx); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	rootMux.HandleFunc("/openapi.json", func(w http.ResponseWriter, r *http.Request) {
		swagger, err := controllerapi.GetSwagger()
		if err != nil {
			http.Error(w, "failed to build swagger", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(swagger); err != nil {
			logger.Printf("encode swagger: %v", err)
		}
	})

	controllerRouter := controllerapi.HandlerWithOptions(controllerHandler, controllerapi.StdHTTPServerOptions{
		BaseRouter: rootMux,
		Middlewares: []controllerapi.MiddlewareFunc{
			httpapi.LoggingMiddleware(logger),
			httpapi.APIKeyMiddleware(apiKey),
		},
	})

	server := &http.Server{
		Addr:              httpAddr,
		Handler:           controllerRouter,
		ReadHeaderTimeout: 5 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		logger.Printf("controller HTTP listening on %s", httpAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatalf("listen and serve: %v", err)
		}
	}()

	<-stop

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer shutdownCancel()

	if err := server.Shutdown(shutdownCtx); err != nil {
		logger.Printf("graceful shutdown: %v", err)
	}
}

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

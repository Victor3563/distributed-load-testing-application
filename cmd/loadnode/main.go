package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode"
)

func main() {
	cfg, err := loadFromEnv()
	if err != nil {
		log.Fatal(err)
	}

	reader, err := loadnode.NewKafkaReader(loadnode.KafkaReaderConfig{
		Brokers: cfg.Brokers,
		Topic:   cfg.Topic,
		GroupID: cfg.GroupID,
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sm := loadnode.NewStateMachine()
	gen := loadnode.NewGenerator(loadnode.GeneratorConfig{Concurrency: cfg.Concurrency})

	var notifier loadnode.StatusNotifier
	var heartbeatNotifier loadnode.HeartbeatNotifier
	if cfg.ControllerURL != "" {
		controllerClient := loadnode.NewHTTPControllerClient(cfg.ControllerURL, cfg.ControllerAPIKey)
		notifier = controllerClient
		heartbeatNotifier = controllerClient
	}

	node := loadnode.NewNode(loadnode.NodeConfig{
		NodeID:       cfg.NodeID,
		BaseCtx:      ctx,
		StateMachine: sm,
		Generator:    gen,
		Notifier:     notifier,
	})

	worker, err := loadnode.NewWorker(loadnode.WorkerConfig{
		NodeID:       cfg.NodeID,
		Reader:       reader,
		StateMachine: sm,
		Preparer:     loadnode.NewDefaultPreparer(node),
		Notifier:     notifier,
	})
	if err != nil {
		log.Fatal(err)
	}

	server := loadnode.NewServer(node, cfg.ListenAddr, cfg.NodeAPIKey)

	if heartbeatNotifier != nil {
		go loadnode.StartHeartbeatLoop(
			ctx,
			cfg.NodeID,
			cfg.DisplayName,
			cfg.AdvertisedAddr,
			sm,
			heartbeatNotifier,
			cfg.HeartbeatInterval,
		)
	}

	go func() {
		log.Printf("HTTP server listening on %s", cfg.ListenAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server: %v", err)
		}
	}()

	log.Printf("worker starting (nodeID=%s)", cfg.NodeID)
	if err := worker.Run(ctx); err != nil {
		log.Fatal(err)
	}

	_ = server.Shutdown(context.Background())
}

type runtimeConfig struct {
	NodeID            string
	DisplayName       string
	Brokers           []string
	Topic             string
	GroupID           string
	ListenAddr        string
	AdvertisedAddr    string
	ControllerURL     string
	ControllerAPIKey  string
	NodeAPIKey        string
	Concurrency       int
	HeartbeatInterval time.Duration
}

func loadFromEnv() (runtimeConfig, error) {
	cfg := runtimeConfig{
		NodeID:           strings.TrimSpace(os.Getenv("LOADNODE_NODE_ID")),
		DisplayName:      strings.TrimSpace(os.Getenv("LOADNODE_DISPLAY_NAME")),
		Brokers:          splitCSV(os.Getenv("LOADNODE_KAFKA_BROKERS")),
		Topic:            strings.TrimSpace(os.Getenv("LOADNODE_KAFKA_TOPIC")),
		GroupID:          strings.TrimSpace(os.Getenv("LOADNODE_KAFKA_GROUP_ID")),
		ListenAddr:       strings.TrimSpace(os.Getenv("LOADNODE_LISTEN_ADDR")),
		AdvertisedAddr:   strings.TrimSpace(os.Getenv("LOADNODE_ADVERTISED_ADDR")),
		ControllerURL:    strings.TrimSpace(os.Getenv("LOADNODE_CONTROLLER_URL")),
		ControllerAPIKey: strings.TrimSpace(os.Getenv("LOADNODE_CONTROLLER_API_KEY")),
		NodeAPIKey:       strings.TrimSpace(os.Getenv("LOADNODE_API_KEY")),
	}

	if s := os.Getenv("LOADNODE_CONCURRENCY"); s != "" {
		if v, err := strconv.Atoi(strings.TrimSpace(s)); err == nil && v > 0 {
			cfg.Concurrency = v
		}
	}
	if s := os.Getenv("LOADNODE_HEARTBEAT_INTERVAL"); s != "" {
		if v, err := time.ParseDuration(strings.TrimSpace(s)); err == nil && v > 0 {
			cfg.HeartbeatInterval = v
		}
	}

	if cfg.NodeID == "" {
		cfg.NodeID = "loadnode-1"
	}
	if cfg.DisplayName == "" {
		cfg.DisplayName = cfg.NodeID
	}
	if cfg.Topic == "" {
		cfg.Topic = "loadnode.assignments"
	}
	if cfg.GroupID == "" {
		cfg.GroupID = "loadnode-" + cfg.NodeID
	}
	if len(cfg.Brokers) == 0 {
		cfg.Brokers = []string{"localhost:9094"}
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":8081"
	}
	if cfg.AdvertisedAddr == "" {
		if strings.HasPrefix(cfg.ListenAddr, ":") {
			cfg.AdvertisedAddr = "127.0.0.1" + cfg.ListenAddr
		} else {
			cfg.AdvertisedAddr = cfg.ListenAddr
		}
	}
	if cfg.Concurrency == 0 {
		cfg.Concurrency = 64
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 5 * time.Second
	}

	return cfg, nil
}

func splitCSV(value string) []string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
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

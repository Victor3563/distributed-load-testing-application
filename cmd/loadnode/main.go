package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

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

	worker, err := loadnode.NewWorker(loadnode.WorkerConfig{
		NodeID:       cfg.NodeID,
		Reader:       reader,
		StateMachine: loadnode.NewStateMachine(),
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := worker.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

type runtimeConfig struct {
	NodeID  string
	Brokers []string
	Topic   string
	GroupID string
}

func loadFromEnv() (runtimeConfig, error) {
	cfg := runtimeConfig{
		NodeID:  strings.TrimSpace(os.Getenv("LOADNODE_NODE_ID")),
		Brokers: splitCSV(os.Getenv("LOADNODE_KAFKA_BROKERS")),
		Topic:   strings.TrimSpace(os.Getenv("LOADNODE_KAFKA_TOPIC")),
		GroupID: strings.TrimSpace(os.Getenv("LOADNODE_KAFKA_GROUP_ID")),
	}

	if cfg.NodeID == "" {
		cfg.NodeID = "loadnode-1"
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

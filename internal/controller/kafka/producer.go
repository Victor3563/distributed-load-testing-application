package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/FoggGhostt/distributed-load-testing-application/internal/loadnode"
	"github.com/segmentio/kafka-go"
)

type AssignmentProducer struct {
	writer *kafka.Writer
}

type Config struct {
	Brokers []string
	Topic   string
}

func NewAssignmentProducer(cfg Config) (*AssignmentProducer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("at least one Kafka broker is required")
	}
	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, fmt.Errorf("Kafka topic is required")
	}

	writer := &kafka.Writer{
		Addr:                   kafka.TCP(cfg.Brokers...),
		Topic:                  cfg.Topic,
		AllowAutoTopicCreation: true,
		RequiredAcks:           kafka.RequireAll,
		BatchTimeout:           500 * time.Millisecond,
	}

	return &AssignmentProducer{writer: writer}, nil
}

func (p *AssignmentProducer) PublishAssignment(ctx context.Context, assignment loadnode.Assignment) error {
	payload, err := json.Marshal(assignment)
	if err != nil {
		return fmt.Errorf("marshal assignment: %w", err)
	}

	if err := p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(assignment.RunID),
		Value: payload,
	}); err != nil {
		return fmt.Errorf("write assignment to Kafka: %w", err)
	}

	return nil
}

func (p *AssignmentProducer) Close() error {
	if p == nil || p.writer == nil {
		return nil
	}
	return p.writer.Close()
}

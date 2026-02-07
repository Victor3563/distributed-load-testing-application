package loadnode

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaReaderConfig struct {
	Brokers                []string
	Topic                  string
	GroupID                string
	MinBytes               int
	MaxBytes               int
	MaxWait                time.Duration
	CommitInterval         time.Duration
	StartOffset            int64
	WatchPartitionChanges  bool
	PartitionWatchInterval time.Duration
}

func NewKafkaReader(cfg KafkaReaderConfig) (MessageReader, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("at least one broker is required")
	}

	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, fmt.Errorf("topic is required")
	}

	if strings.TrimSpace(cfg.GroupID) == "" {
		return nil, fmt.Errorf("group id is required")
	}

	if cfg.MinBytes == 0 {
		cfg.MinBytes = 1
	}

	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 10e6
	}

	if cfg.MaxWait == 0 {
		cfg.MaxWait = 2 * time.Second
	}

	if cfg.StartOffset == 0 {
		cfg.StartOffset = kafka.FirstOffset
	}

	if err := ensureTopicExists(context.Background(), cfg.Brokers[0], cfg.Topic); err != nil {
		return nil, fmt.Errorf("ensure kafka topic exists: %w", err)
	}

	reader := kafka.NewReader(buildKafkaReaderConfig(cfg))

	return &kafkaReaderAdapter{reader: reader}, nil
}

func buildKafkaReaderConfig(cfg KafkaReaderConfig) kafka.ReaderConfig {
	if cfg.WatchPartitionChanges == false {
		cfg.WatchPartitionChanges = true
	}
	if cfg.PartitionWatchInterval == 0 {
		cfg.PartitionWatchInterval = 2 * time.Second
	}

	return kafka.ReaderConfig{
		Brokers:                cfg.Brokers,
		GroupID:                cfg.GroupID,
		Topic:                  cfg.Topic,
		MinBytes:               cfg.MinBytes,
		MaxBytes:               cfg.MaxBytes,
		MaxWait:                cfg.MaxWait,
		CommitInterval:         cfg.CommitInterval,
		StartOffset:            cfg.StartOffset,
		WatchPartitionChanges:  cfg.WatchPartitionChanges,
		PartitionWatchInterval: cfg.PartitionWatchInterval,
	}
}

func ensureTopicExists(ctx context.Context, broker, topic string) error {
	conn, err := kafka.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()

	controller, err := conn.Controller()
	if err != nil {
		return err
	}

	controllerConn, err := kafka.DialContext(ctx, "tcp", net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port)))
	if err != nil {
		return err
	}
	defer controllerConn.Close()

	return controllerConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     1,
		ReplicationFactor: 1,
	})
}

type kafkaReaderAdapter struct {
	reader *kafka.Reader
}

func (r *kafkaReaderAdapter) FetchMessage(ctx context.Context) (Message, error) {
	message, err := r.reader.FetchMessage(ctx)
	if err != nil {
		return Message{}, err
	}

	return Message{
		Key:       message.Key,
		Value:     message.Value,
		Headers:   fromKafkaHeaders(message.Headers),
		Partition: message.Partition,
		Offset:    message.Offset,
		raw:       message,
	}, nil
}

func (r *kafkaReaderAdapter) CommitMessages(ctx context.Context, msgs ...Message) error {
	kafkaMessages := make([]kafka.Message, 0, len(msgs))
	for _, msg := range msgs {
		if rawMessage, ok := msg.raw.(kafka.Message); ok {
			kafkaMessages = append(kafkaMessages, rawMessage)
			continue
		}

		kafkaMessages = append(kafkaMessages, kafka.Message{
			Key:       msg.Key,
			Value:     msg.Value,
			Headers:   toKafkaHeaders(msg.Headers),
			Partition: msg.Partition,
			Offset:    msg.Offset,
		})
	}

	return r.reader.CommitMessages(ctx, kafkaMessages...)
}

func (r *kafkaReaderAdapter) Close() error {
	return r.reader.Close()
}

func fromKafkaHeaders(headers []kafka.Header) []MessageHeader {
	result := make([]MessageHeader, 0, len(headers))
	for _, header := range headers {
		result = append(result, MessageHeader{
			Key:   header.Key,
			Value: header.Value,
		})
	}

	return result
}

func toKafkaHeaders(headers []MessageHeader) []kafka.Header {
	result := make([]kafka.Header, 0, len(headers))
	for _, header := range headers {
		result = append(result, kafka.Header{
			Key:   header.Key,
			Value: header.Value,
		})
	}

	return result
}

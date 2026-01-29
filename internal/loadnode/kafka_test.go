package loadnode

import (
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestBuildKafkaReaderConfigEnablesPartitionWatching(t *testing.T) {
	t.Parallel()

	cfg := buildKafkaReaderConfig(KafkaReaderConfig{
		Brokers:     []string{"localhost:9094"},
		Topic:       "assignments",
		GroupID:     "node-1",
		MinBytes:    1,
		MaxBytes:    1024,
		MaxWait:     time.Second,
		StartOffset: kafka.FirstOffset,
	})

	if !cfg.WatchPartitionChanges {
		t.Fatal("WatchPartitionChanges should be enabled")
	}
	if cfg.PartitionWatchInterval != 2*time.Second {
		t.Fatalf("PartitionWatchInterval = %v, want %v", cfg.PartitionWatchInterval, 2*time.Second)
	}
}

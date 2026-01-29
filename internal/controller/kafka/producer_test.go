package kafka

import "testing"

func TestNewAssignmentProducerValidation(t *testing.T) {
	t.Parallel()

	if _, err := NewAssignmentProducer(Config{}); err == nil {
		t.Fatal("expected error when brokers are missing")
	}

	if _, err := NewAssignmentProducer(Config{Brokers: []string{"localhost:9094"}}); err == nil {
		t.Fatal("expected error when topic is missing")
	}

	producer, err := NewAssignmentProducer(Config{
		Brokers: []string{"localhost:9094"},
		Topic:   "assignments",
	})
	if err != nil {
		t.Fatalf("NewAssignmentProducer() error = %v", err)
	}
	if producer == nil {
		t.Fatal("expected producer instance, got nil")
	}
	if err := producer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
}

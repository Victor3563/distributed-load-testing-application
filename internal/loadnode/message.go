package loadnode

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

type Assignment struct {
	RunID               string            `json:"runId"`
	Version             string            `json:"version,omitempty"`
	Attempt             int               `json:"attempt,omitempty"`
	PublishedAt         time.Time         `json:"publishedAt,omitempty"`
	ReadyTimeoutSeconds int               `json:"readyTimeoutSeconds,omitempty"`
	TargetNodeIDs       []string          `json:"targetNodeIds,omitempty"`
	ExcludedNodeIDs     []string          `json:"excludedNodeIds,omitempty"`
	Configuration       LoadConfiguration `json:"configuration"`
}

func (a Assignment) Validate() error {
	if strings.TrimSpace(a.RunID) == "" {
		return fmt.Errorf("runId must not be empty")
	}

	if err := a.Configuration.Validate(); err != nil {
		return fmt.Errorf("configuration: %w", err)
	}

	return nil
}

func (a Assignment) TargetsNode(nodeID string) bool {
	if nodeID == "" {
		return true
	}

	if len(a.TargetNodeIDs) > 0 && !slices.Contains(a.TargetNodeIDs, nodeID) {
		return false
	}

	return !slices.Contains(a.ExcludedNodeIDs, nodeID)
}

type Message struct {
	Key       []byte
	Value     []byte
	Headers   []MessageHeader
	Partition int
	Offset    int64
	raw       any
}

type MessageHeader struct {
	Key   string
	Value []byte
}

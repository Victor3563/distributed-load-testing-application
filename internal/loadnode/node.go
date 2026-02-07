package loadnode

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
)

// Node is the central coordinator of a load-testing node. It owns
// the state machine, the prepared plan, and bridges the Worker (Kafka
// consumer), the HTTP API, the Generator, and the StatusNotifier.
type Node struct {
	mu sync.RWMutex

	nodeID       string
	baseCtx      context.Context
	stateMachine *StateMachine
	preparedPlan *PreparedPlan
	generator    *Generator
	notifier     StatusNotifier
	runCancel    context.CancelFunc
}

type NodeConfig struct {
	NodeID       string
	BaseCtx      context.Context
	StateMachine *StateMachine
	Generator    *Generator
	Notifier     StatusNotifier
}

func NewNode(cfg NodeConfig) *Node {
	node := &Node{
		nodeID:       cfg.NodeID,
		baseCtx:      cfg.BaseCtx,
		stateMachine: cfg.StateMachine,
		generator:    cfg.Generator,
		notifier:     cfg.Notifier,
	}

	if node.generator != nil {
		node.generator.SetNodeID(cfg.NodeID)
	}

	return node
}

func (n *Node) ID() string                            { return n.nodeID }
func (n *Node) StateMachine() *StateMachine           { return n.stateMachine }
func (n *Node) GeneratorMetrics() Metrics             { return n.generator.Metrics() }
func (n *Node) PrometheusMetrics() *PrometheusMetrics { return n.generator.PrometheusMetrics() }

func (n *Node) SetPreparedPlan(plan *PreparedPlan) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.preparedPlan = plan
}

func (n *Node) PreparedPlan() *PreparedPlan {
	n.mu.RLock()
	defer n.mu.RUnlock()
	return n.preparedPlan
}

// StartTest transitions the node to running and launches the generator
// in a background goroutine. When generation finishes the node transitions
// to finished (or failed) and notifies the controller.
func (n *Node) StartTest() error {
	if err := n.stateMachine.Start(); err != nil {
		return err
	}

	plan := n.PreparedPlan()
	if plan == nil {
		_ = n.stateMachine.Fail(fmt.Errorf("no prepared plan"))
		return fmt.Errorf("no prepared plan available")
	}

	runCtx, cancel := context.WithCancel(n.baseCtx)
	n.mu.Lock()
	n.runCancel = cancel
	n.mu.Unlock()

	n.notify(plan.RunID, StateRunning, "")

	go func() {
		defer cancel()

		err := n.generator.Run(runCtx, plan)

		if err != nil && !errors.Is(err, context.Canceled) {
			_ = n.stateMachine.Fail(err)
			n.notify(plan.RunID, StateFailed, err.Error())
			return
		}

		if errors.Is(err, context.Canceled) {
			log.Printf("load generation cancelled for run %s", plan.RunID)
			return
		}

		_ = n.stateMachine.Finish()
		n.notify(plan.RunID, StateFinished, "")
	}()

	return nil
}

func (n *Node) notify(runID string, state State, errMsg string) {
	if n.notifier == nil {
		return
	}
	if err := n.notifier.NotifyStatus(context.Background(), n.nodeID, runID, state, errMsg); err != nil {
		log.Printf("failed to notify controller: %v", err)
	}
}

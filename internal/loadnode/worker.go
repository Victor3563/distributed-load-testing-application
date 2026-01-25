package loadnode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var ErrMessageNotForNode = errors.New("message is not intended for this node")
var ErrActiveAssignmentInProgress = errors.New("active assignment is still in progress")

const activeAssignmentRetryInterval = 250 * time.Millisecond

type MessageReader interface {
	FetchMessage(ctx context.Context) (Message, error)
	CommitMessages(ctx context.Context, msgs ...Message) error
	Close() error
}

type Preparer interface {
	Prepare(ctx context.Context, assignment Assignment) error
}

type PreparerFunc func(ctx context.Context, assignment Assignment) error

func (f PreparerFunc) Prepare(ctx context.Context, assignment Assignment) error {
	return f(ctx, assignment)
}

type WorkerConfig struct {
	NodeID       string
	Reader       MessageReader
	StateMachine *StateMachine
	Preparer     Preparer
	Notifier     StatusNotifier
}

type Worker struct {
	nodeID       string
	reader       MessageReader
	stateMachine *StateMachine
	preparer     Preparer
	notifier     StatusNotifier
}

func NewWorker(cfg WorkerConfig) (*Worker, error) {
	if cfg.Reader == nil {
		return nil, fmt.Errorf("reader is required")
	}

	if cfg.StateMachine == nil {
		return nil, fmt.Errorf("state machine is required")
	}

	preparer := cfg.Preparer
	if preparer == nil {
		preparer = PreparerFunc(func(context.Context, Assignment) error {
			return nil
		})
	}

	return &Worker{
		nodeID:       cfg.NodeID,
		reader:       cfg.Reader,
		stateMachine: cfg.StateMachine,
		preparer:     preparer,
		notifier:     cfg.Notifier,
	}, nil
}

func (w *Worker) Run(ctx context.Context) error {
	defer w.reader.Close()

	for {
		if err := w.PollOnce(ctx); err != nil {
			if errors.Is(err, ErrActiveAssignmentInProgress) {
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(activeAssignmentRetryInterval):
					continue
				}
			}

			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil
			}

			return err
		}
	}
}

func (w *Worker) PollOnce(ctx context.Context) error {
	if w.stateMachine.HasActiveAssignment() {
		return ErrActiveAssignmentInProgress
	}

	message, err := w.reader.FetchMessage(ctx)
	if err != nil {
		return fmt.Errorf("fetch message: %w", err)
	}

	processErr := w.processMessage(ctx, message)
	commitErr := w.reader.CommitMessages(ctx, message)
	if commitErr != nil {
		return fmt.Errorf("commit message: %w", commitErr)
	}

	if processErr != nil && !errors.Is(processErr, ErrMessageNotForNode) && !errors.Is(processErr, ErrRunAlreadyProcessed) {
		_ = w.stateMachine.Fail(processErr)
	}

	return nil
}

func (w *Worker) notifyStatus(ctx context.Context, runID string, state State) error {
	if w.notifier == nil {
		return nil
	}
	return w.notifier.NotifyStatus(ctx, w.nodeID, runID, state, "")
}

func (w *Worker) processMessage(ctx context.Context, message Message) error {
	var assignment Assignment
	if err := json.Unmarshal(message.Value, &assignment); err != nil {
		return fmt.Errorf("decode assignment: %w", err)
	}

	if err := assignment.Validate(); err != nil {
		return fmt.Errorf("validate assignment: %w", err)
	}

	if !assignment.TargetsNode(w.nodeID) {
		return ErrMessageNotForNode
	}

	if err := w.stateMachine.AcceptAssignment(assignment); err != nil {
		return err
	}

	if err := w.notifyStatus(ctx, assignment.RunID, StatePreparing); err != nil {
		return fmt.Errorf("notify preparing: %w", err)
	}

	if err := w.preparer.Prepare(ctx, assignment); err != nil {
		return fmt.Errorf("prepare assignment: %w", err)
	}

	if err := w.stateMachine.MarkReady(); err != nil {
		return err
	}

	if err := w.notifyStatus(ctx, assignment.RunID, StateReady); err != nil {
		return fmt.Errorf("notify ready: %w", err)
	}

	return nil
}

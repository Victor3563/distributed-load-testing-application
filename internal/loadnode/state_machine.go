package loadnode

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrRunAlreadyProcessed = errors.New("run already processed")

type State string

const (
	StateCreated   State = "created"
	StatePreparing State = "preparing"
	StateReady     State = "ready"
	StateRunning   State = "running"
	StateFinished  State = "finished"
	StateFailed    State = "failed"
	StateSkipped   State = "skipped"
	StateTimedOut  State = "timed_out"
)

type Snapshot struct {
	State      State
	RunID      string
	UpdatedAt  time.Time
	LastError  string
	Assignment *Assignment
}

type StateMachine struct {
	mu        sync.RWMutex
	state     State
	runID     string
	updatedAt time.Time
	lastError string

	assignment *Assignment
	processed  map[string]struct{}
}

func NewStateMachine() *StateMachine {
	return &StateMachine{
		state:     StateCreated,
		updatedAt: time.Now().UTC(),
		processed: make(map[string]struct{}),
	}
}

func (s *StateMachine) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snapshot := Snapshot{
		State:     s.state,
		RunID:     s.runID,
		UpdatedAt: s.updatedAt,
		LastError: s.lastError,
	}

	if s.assignment != nil {
		assignmentCopy := *s.assignment
		snapshot.Assignment = &assignmentCopy
	}

	return snapshot
}

func (s *StateMachine) HasActiveAssignment() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	switch s.state {
	case StatePreparing, StateReady, StateRunning:
		return true
	default:
		return false
	}
}

func (s *StateMachine) AcceptAssignment(assignment Assignment) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.processed[assignment.RunID]; ok {
		return ErrRunAlreadyProcessed
	}

	switch s.state {
	case StateCreated, StateFinished, StateFailed:
	default:
		if s.runID == assignment.RunID {
			return ErrRunAlreadyProcessed
		}

		return fmt.Errorf("cannot accept assignment in state %s", s.state)
	}

	assignmentCopy := assignment
	s.assignment = &assignmentCopy
	s.runID = assignment.RunID
	s.state = StatePreparing
	s.lastError = ""
	s.updatedAt = time.Now().UTC()
	s.processed[assignment.RunID] = struct{}{}

	return nil
}

func (s *StateMachine) MarkReady() error {
	return s.transition(StateReady, StatePreparing)
}

func (s *StateMachine) Start() error {
	return s.transition(StateRunning, StateReady)
}

func (s *StateMachine) Finish() error {
	return s.transition(StateFinished, StateRunning)
}

func (s *StateMachine) Fail(cause error) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch s.state {
	case StateCreated, StatePreparing, StateReady, StateRunning:
	default:
		return fmt.Errorf("cannot transition from %s to %s", s.state, StateFailed)
	}

	s.state = StateFailed
	if cause != nil {
		s.lastError = cause.Error()
	}
	s.updatedAt = time.Now().UTC()

	return nil
}

func (s *StateMachine) transition(next State, allowedFrom State) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.state != allowedFrom {
		return fmt.Errorf("cannot transition from %s to %s", s.state, next)
	}

	s.state = next
	s.updatedAt = time.Now().UTC()
	if next != StateFailed {
		s.lastError = ""
	}

	return nil
}

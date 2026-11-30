package statemachine

import (
	"context"
	"time"
)

// StateMachine dispatches tasks to handlers by status and resolves their transitions.
// Configure the machine and register its nodes and transitions before calling Start.
type StateMachine struct {
}

// NewStateMachine creates a machine with the default settings for the given provider.
func NewStateMachine(taskProvider TaskProvider) *StateMachine {
	return &StateMachine{}
}

// WithWorkerCount sets the number of concurrent workers and returns s.
// The count must be positive.
func (s *StateMachine) WithWorkerCount(workerCount int) *StateMachine {
	return s
}

// WithTryCountLimit sets the task attempt limit and returns s.
func (s *StateMachine) WithTryCountLimit(tryCountLimit int) *StateMachine {
	return s
}

// WithIdlePollInterval sets the delay before polling again after GetTask returns
// (nil, nil) and returns s. The interval must be non-negative. Use zero with a
// blocking provider to poll again immediately. Stop interrupts the delay.
func (s *StateMachine) WithIdlePollInterval(idlePollInterval time.Duration) *StateMachine {
	return s
}

// AddNode registers the handler for the status named by nodeName.
func (s *StateMachine) AddNode(nodeName string, handler Handler) error {
	return nil
}

// AddTransition registers the destination for a transition name and source status.
// The same name may be used with different source statuses.
func (s *StateMachine) AddTransition(transitionName, fromStatus, toStatus string) error {
	return nil
}

// Start validates the configuration and starts the workers in the background.
func (s *StateMachine) Start() error {
	return nil
}

// Stop signals workers to stop fetching tasks and waits for in-flight handlers
// and result writes. The context bounds how long Stop waits.
func (s *StateMachine) Stop(ctx context.Context) error {
	return nil
}

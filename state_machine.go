package statemachine

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

const (
	defaultWorkerCount      = 1
	defaultTryCountLimit    = 3
	defaultIdlePollInterval = 100 * time.Millisecond
	errorRetryInterval      = time.Second
)

// ErrTryCountLimit marks an unsuccessful task that should no longer be retried.
var ErrTryCountLimit = errors.New("task attempt limit reached")

type transitionKey struct {
	status string
	name   string
}

// StateMachine dispatches tasks to handlers by status and resolves their transitions.
// Configure the machine and register its nodes and transitions before calling Start.
type StateMachine struct {
	mu               sync.Mutex
	provider         TaskProvider
	workerCount      int
	tryCountLimit    int
	idlePollInterval time.Duration
	nodes            map[string]Handler
	transitions      map[transitionKey]string
	cancel           context.CancelFunc
	done             chan struct{}
}

// NewStateMachine creates a machine with one worker, three attempts per status,
// and a 100 ms delay when the provider returns no task.
func NewStateMachine(taskProvider TaskProvider) *StateMachine {
	return &StateMachine{
		provider:         taskProvider,
		workerCount:      defaultWorkerCount,
		tryCountLimit:    defaultTryCountLimit,
		idlePollInterval: defaultIdlePollInterval,
		nodes:            make(map[string]Handler),
		transitions:      make(map[transitionKey]string),
	}
}

// WithWorkerCount sets the number of concurrent workers and returns s.
// The count must be positive. Calls during a run have no effect.
func (s *StateMachine) WithWorkerCount(workerCount int) *StateMachine {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done == nil {
		s.workerCount = workerCount
	}
	return s
}

// WithTryCountLimit sets the attempt limit per status and returns s.
// Zero allows unlimited attempts. Calls during a run have no effect.
func (s *StateMachine) WithTryCountLimit(tryCountLimit int) *StateMachine {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done == nil {
		s.tryCountLimit = tryCountLimit
	}
	return s
}

// WithIdlePollInterval sets the delay before polling again after GetTask returns
// (nil, nil) and returns s. The interval must be non-negative. Use zero with a
// blocking provider. Stop interrupts the delay. Calls during a run have no effect.
func (s *StateMachine) WithIdlePollInterval(idlePollInterval time.Duration) *StateMachine {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done == nil {
		s.idlePollInterval = idlePollInterval
	}
	return s
}

// AddNode registers the handler for the status named by nodeName.
func (s *StateMachine) AddNode(nodeName string, handler Handler) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done != nil {
		return errors.New("cannot register a node during a run")
	}
	if nodeName == "" || handler == nil {
		return errors.New("node requires a status and a handler")
	}
	if _, exists := s.nodes[nodeName]; exists {
		return fmt.Errorf("handler for status %q is already registered", nodeName)
	}
	if s.nodes == nil {
		s.nodes = make(map[string]Handler)
	}
	s.nodes[nodeName] = handler
	return nil
}

// AddTransition registers the destination for a transition name and source status.
// The same name may be used with different source statuses. A destination without
// a handler is terminal and the provider should keep such tasks out of the queue.
func (s *StateMachine) AddTransition(transitionName, fromStatus, toStatus string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done != nil {
		return errors.New("cannot register a transition during a run")
	}
	if transitionName == "" || fromStatus == "" || toStatus == "" {
		return errors.New("transition requires a name, source status, and destination status")
	}
	key := transitionKey{status: fromStatus, name: transitionName}
	if _, exists := s.transitions[key]; exists {
		return fmt.Errorf("transition %q from status %q is already registered", transitionName, fromStatus)
	}
	if s.transitions == nil {
		s.transitions = make(map[transitionKey]string)
	}
	s.transitions[key] = toStatus
	return nil
}

// Start validates the configuration and starts the workers in the background.
// A machine can be started again once its previous run has stopped.
func (s *StateMachine) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case s.done != nil:
		return errors.New("state machine is already running or stopping")
	case s.provider == nil:
		return errors.New("task provider is required")
	case s.workerCount <= 0:
		return errors.New("worker count must be positive")
	case s.tryCountLimit < 0:
		return errors.New("attempt limit must be non-negative")
	case s.idlePollInterval < 0:
		return errors.New("idle poll interval must be non-negative")
	case len(s.nodes) == 0:
		return errors.New("at least one node is required")
	}
	for key := range s.transitions {
		if s.nodes[key.status] == nil {
			return fmt.Errorf("transition %q has no handler for source status %q", key.name, key.status)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.done = make(chan struct{})

	var workers sync.WaitGroup
	workers.Add(s.workerCount)
	for i := 0; i < s.workerCount; i++ {
		go func() {
			defer workers.Done()
			s.runWorker(ctx)
		}()
	}
	go func() {
		workers.Wait()
		s.mu.Lock()
		defer s.mu.Unlock()
		close(s.done)
		s.done = nil
		s.cancel = nil
	}()
	return nil
}

// Stop signals workers to stop fetching tasks and waits for in-flight handlers
// and result writes. If ctx expires, shutdown continues in the background.
func (s *StateMachine) Stop(ctx context.Context) error {
	s.mu.Lock()
	done := s.done
	if done != nil {
		s.cancel()
	}
	s.mu.Unlock()
	if done == nil {
		return nil
	}

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

func (s *StateMachine) runWorker(ctx context.Context) {
	// Complete tasks already handed out even if fetching is canceled.
	processCtx := context.WithoutCancel(ctx)
	for ctx.Err() == nil {
		task, err := s.provider.GetTask(ctx)
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return
			}
			log.Printf("statemachine: get task: %v", err)
			waitForPoll(ctx, errorRetryInterval)
		case task == nil:
			waitForPoll(ctx, s.idlePollInterval)
		default:
			result := s.processTask(processCtx, task)
			if err := s.provider.SaveProcessResult(processCtx, task, result); err != nil {
				log.Printf("statemachine: save result for status %q: %v", result.Status, err)
				waitForPoll(ctx, errorRetryInterval)
			}
		}
	}
}

func waitForPoll(ctx context.Context, delay time.Duration) {
	if delay == 0 {
		return
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

func (s *StateMachine) processTask(ctx context.Context, task Task) ProcessResult {
	status := task.GetStatus()
	result := ProcessResult{Status: status, NextStatus: status}
	tryCount := task.GetTryCount()
	if s.tryCountLimit > 0 && tryCount >= s.tryCountLimit {
		result.Err = ErrTryCountLimit
		return result
	}

	handler := s.nodes[status]
	if handler == nil {
		result.Err = fmt.Errorf("no handler for status %q", status)
	} else {
		startedAt := time.Now()
		transition, err := handler(ctx, task)
		result.Duration = time.Since(startedAt)
		result.TransitionName = transition.TransitionName
		result.Err = err
		if err == nil {
			key := transitionKey{status: status, name: transition.TransitionName}
			if nextStatus, exists := s.transitions[key]; exists {
				result.NextStatus = nextStatus
				result.NextRunAt = transition.NextRunAt
				return result
			}
			result.Err = fmt.Errorf("unknown transition %q from status %q", key.name, key.status)
		}
	}

	if s.tryCountLimit > 0 && tryCount >= s.tryCountLimit-1 {
		result.Err = errors.Join(result.Err, ErrTryCountLimit)
	} else {
		result.NextRunAt = time.Now().Add(errorRetryInterval)
	}
	return result
}

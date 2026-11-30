package statemachine

import (
	"context"
	"time"
)

// TaskProvider supplies tasks and records their processing results.
// Its methods may be called concurrently by different workers.
type TaskProvider interface {
	// GetTask obtains a ready task. A polling implementation returns (nil, nil)
	// when no task is ready. Return a nil Task interface for that case.
	// A blocking implementation waits for a task or returns ctx.Err() when
	// the context is canceled.
	// Reserve the task atomically if it must be processed by only one worker.
	GetTask(ctx context.Context) (Task, error)

	// SaveProcessResult records the outcome of an attempt. If GetTask reserved
	// the task, verify that the reservation is still valid when saving.
	// Increment the attempt count if the status stays the same and reset it
	// if the status changes. Retire tasks whose result matches ErrTryCountLimit
	// via errors.Is. The machine logs save errors and leaves recovery to the provider.
	SaveProcessResult(ctx context.Context, task Task, processResult ProcessResult) error
}

// Task exposes the current status and attempt count of a work item.
type Task interface {
	GetStatus() string
	// GetTryCount returns the number of previous attempts in the current status.
	GetTryCount() int
}

// ProcessResult describes the outcome of processing a task.
// On error, NextStatus is the original status and NextRunAt is the retry
// time unless the attempt limit was reached. A successful result with a
// zero NextRunAt has no scheduling delay.
type ProcessResult struct {
	Status         string
	NextStatus     string
	TransitionName string
	NextRunAt      time.Time
	Duration       time.Duration
	Err            error
}

// Transition identifies the transition to take from the task's current status
// and specifies when the task should next run.
type Transition struct {
	TransitionName string
	NextRunAt      time.Time
}

// Handler processes a task in its current status and returns a registered
// transition or an error. On error the machine keeps the current status and
// schedules a retry after one second if attempts remain. Handlers may be
// called concurrently. Stop allows handlers in progress to finish.
type Handler func(ctx context.Context, task Task) (Transition, error)

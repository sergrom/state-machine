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
	SaveProcessResult(ctx context.Context, task Task, processResult ProcessResult) error
}

// Task exposes the current status and attempt count of a work item.
type Task interface {
	GetStatus() string
	GetTryCount() int
}

// ProcessResult describes the outcome of a processing attempt.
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

// Handler processes a task in its current status and returns a transition or an error.
type Handler func(ctx context.Context, task Task) (Transition, error)

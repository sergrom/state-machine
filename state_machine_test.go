package statemachine

import (
	"context"
	"errors"
	"testing"
	"time"
)

type testTask struct {
	attempts int
}

func (testTask) GetStatus() string  { return "pending" }
func (t testTask) GetTryCount() int { return t.attempts }

type testProvider struct {
	tasks   chan Task
	results chan ProcessResult
}

func (p testProvider) GetTask(ctx context.Context) (Task, error) {
	select {
	case task := <-p.tasks:
		return task, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (p testProvider) SaveProcessResult(ctx context.Context, _ Task, result ProcessResult) error {
	select {
	case p.results <- result:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestWorkerSavesTransitionsAndFailures(t *testing.T) {
	provider := testProvider{make(chan Task, 3), make(chan ProcessResult, 3)}
	machine := NewStateMachine(provider).WithIdlePollInterval(0).WithTryCountLimit(3)
	handlerErr := errors.New("temporary failure")
	nextRunAt := time.Now().Add(time.Minute)

	if err := machine.AddNode("pending", func(_ context.Context, task Task) (Transition, error) {
		if task.GetTryCount() > 0 {
			return Transition{TransitionName: "complete"}, handlerErr
		}
		return Transition{TransitionName: "complete", NextRunAt: nextRunAt}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := machine.AddTransition("complete", "pending", "done"); err != nil {
		t.Fatal(err)
	}
	for attempts := 0; attempts < 3; attempts++ {
		provider.tasks <- testTask{attempts: attempts}
	}
	if err := machine.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := machine.Stop(ctx); err != nil {
			t.Error(err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	nextResult := func() ProcessResult {
		t.Helper()
		select {
		case result := <-provider.results:
			return result
		case <-ctx.Done():
			t.Fatal("timed out waiting for result")
			return ProcessResult{}
		}
	}

	if result := nextResult(); result.Err != nil || result.NextStatus != "done" || !result.NextRunAt.Equal(nextRunAt) {
		t.Fatalf("successful transition: %+v", result)
	}
	if result := nextResult(); !errors.Is(result.Err, handlerErr) || result.NextStatus != "pending" || result.NextRunAt.IsZero() {
		t.Fatalf("retry: %+v", result)
	}
	if result := nextResult(); !errors.Is(result.Err, ErrTryCountLimit) || !errors.Is(result.Err, handlerErr) || !result.NextRunAt.IsZero() {
		t.Fatalf("attempt limit: %+v", result)
	}
}

func TestStopWaitsForInFlightResult(t *testing.T) {
	provider := testProvider{make(chan Task, 1), make(chan ProcessResult, 1)}
	provider.tasks <- testTask{}
	machine := NewStateMachine(provider)
	started := make(chan struct{})
	release := make(chan struct{})
	if err := machine.AddNode("pending", func(ctx context.Context, _ Task) (Transition, error) {
		close(started)
		<-release
		return Transition{TransitionName: "complete"}, ctx.Err()
	}); err != nil {
		t.Fatal(err)
	}
	if err := machine.AddTransition("complete", "pending", "done"); err != nil {
		t.Fatal(err)
	}
	if err := machine.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		close(release)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := machine.Stop(ctx); err != nil {
			t.Error(err)
		}
		select {
		case result := <-provider.results:
			if result.Err != nil || result.NextStatus != "done" {
				t.Errorf("unexpected result during shutdown: %+v", result)
			}
		default:
			t.Error("shutdown completed before saving the result")
		}
	}()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := machine.Stop(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Stop with in-flight handler: %v", err)
	}
}

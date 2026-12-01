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

	success := nextResult()
	if success.Err != nil || success.NextStatus != "done" || !success.NextRunAt.Equal(nextRunAt) {
		t.Fatalf("successful transition: %+v", success)
	}
	if result := nextResult(); !errors.Is(result.Err, handlerErr) || result.NextStatus != "pending" || result.NextRunAt.IsZero() {
		t.Fatalf("retry: %+v", result)
	}
	if result := nextResult(); !errors.Is(result.Err, ErrTryCountLimit) || !errors.Is(result.Err, handlerErr) || !result.NextRunAt.IsZero() {
		t.Fatalf("attempt limit: %+v", result)
	}
	if err := machine.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	stats := machine.Statistics()
	if len(stats.Nodes) != 1 || stats.Nodes[0].Status != "pending" ||
		stats.Nodes[0].Success != (WindowCounts{1, 1, 1}) || stats.Nodes[0].Errors != (WindowCounts{2, 2, 2}) ||
		stats.Nodes[0].AverageSuccessDuration != (WindowDurations{success.Duration, success.Duration, success.Duration}) {
		t.Fatalf("handler statistics: %+v", stats.Nodes)
	}
	if len(stats.Transitions) != 1 || stats.Transitions[0].Count != (WindowCounts{1, 1, 1}) {
		t.Fatalf("transition statistics: %+v", stats.Transitions)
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

func TestAddNodesIsAtomic(t *testing.T) {
	machine := NewStateMachine(nil)
	handler := func(context.Context, Task) (Transition, error) { return Transition{}, nil }
	node := NodeSpec{Name: "pending", Handler: handler}
	if err := machine.AddNodes(node, node); err == nil {
		t.Fatal("expected duplicate node to fail")
	}
	if err := machine.AddNodes(node, NodeSpec{Name: "ready", Handler: nil}); err == nil {
		t.Fatal("expected nil handler to fail")
	}
	if err := machine.AddNode("pending", handler); err != nil {
		t.Fatalf("registering node after failed batches: %v", err)
	}
	if err := machine.AddNodes(NodeSpec{Name: "ready", Handler: handler}, node); err == nil {
		t.Fatal("expected previously registered node to fail")
	}
	if err := machine.AddNodes(NodeSpec{Name: "ready", Handler: handler}); err != nil {
		t.Fatalf("registering ready node after failed batch: %v", err)
	}
}

func TestAddTransitionsIsAtomic(t *testing.T) {
	machine := NewStateMachine(nil)
	first := TransitionSpec{Name: "complete", FromStatus: "pending", ToStatus: "done"}
	second := TransitionSpec{Name: "complete", FromStatus: "ready", ToStatus: "done"}
	if err := machine.AddTransitions(first, first); err == nil {
		t.Fatal("expected duplicate transition to fail")
	}
	if err := machine.AddTransitions(first, TransitionSpec{}); err == nil {
		t.Fatal("expected invalid transition to fail")
	}
	if err := machine.AddTransition(first.Name, first.FromStatus, first.ToStatus); err != nil {
		t.Fatalf("registering transition after failed batches: %v", err)
	}
	if err := machine.AddTransitions(second, first); err == nil {
		t.Fatal("expected previously registered transition to fail")
	}
	third := TransitionSpec{Name: "complete", FromStatus: "checking", ToStatus: "done"}
	if err := machine.AddTransitions(second, third); err != nil {
		t.Fatalf("registering same name from different statuses: %v", err)
	}
}

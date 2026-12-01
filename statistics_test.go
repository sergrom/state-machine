package statemachine

import (
	"context"
	"testing"
	"time"
)

func TestStatisticsWindowBoundaries(t *testing.T) {
	totals := make(map[string]WindowCounts)
	for _, age := range []int64{0, 299, 300, 899, 900, 3599} {
		addToWindows(totals, map[string]uint64{"pending": 1}, age)
	}
	if got, want := totals["pending"], (WindowCounts{Minutes5: 2, Minutes15: 4, Minutes60: 6}); got != want {
		t.Fatalf("window counts = %+v, want %+v", got, want)
	}

	var stats rollingStatistics
	stats.bucket(42).handlers = map[handlerOutcome]uint64{{status: "pending"}: 1}
	if got := stats.bucket(42 + statisticsSeconds); len(got.handlers) != 0 {
		t.Fatal("reused bucket still contains expired counts")
	}
}

func TestAverageSuccessDurationAcrossWindows(t *testing.T) {
	machine := NewStateMachine(nil)
	handler := func(context.Context, Task) (Transition, error) { return Transition{}, nil }
	if err := machine.AddNodes(NodeSpec{Name: "pending", Handler: handler}, NodeSpec{Name: "unused", Handler: handler}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	for _, sample := range []struct {
		age, count, elapsedMillis int64
	}{
		{60, 2, 6}, {600, 1, 6}, {1800, 1, 12}, {3700, 1, 100},
	} {
		bucket := machine.statistics.bucket(now - sample.age)
		bucket.handlers = map[handlerOutcome]uint64{{status: "pending"}: uint64(sample.count)}
		bucket.successNanoseconds = map[string]uint64{"pending": uint64(time.Duration(sample.elapsedMillis) * time.Millisecond)}
	}
	machine.statistics.recordHandler("pending", true, time.Second)
	stats := machine.Statistics()
	want := WindowDurations{3 * time.Millisecond, 4 * time.Millisecond, 6 * time.Millisecond}
	if got := stats.Nodes[0].AverageSuccessDuration; got != want {
		t.Fatalf("average duration = %+v, want %+v", got, want)
	}
	if got := stats.Nodes[1].AverageSuccessDuration; got != (WindowDurations{}) {
		t.Fatalf("unused handler has nonzero average: %+v", got)
	}
}

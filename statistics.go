package statemachine

import (
	"sync"
	"time"
)

const statisticsSeconds = 60 * 60

// WindowCounts contains counts over rolling windows at one-second resolution.
type WindowCounts struct {
	Minutes5  uint64
	Minutes15 uint64
	Minutes60 uint64
}

// WindowDurations contains durations for the same rolling windows as WindowCounts.
type WindowDurations struct {
	Minutes5  time.Duration
	Minutes15 time.Duration
	Minutes60 time.Duration
}

// NodeStatistics describes handler completions by status and outcome.
type NodeStatistics struct {
	Status  string
	Success WindowCounts
	Errors  WindowCounts

	// AverageSuccessDuration is zero for windows without successful calls.
	AverageSuccessDuration WindowDurations
}

// TransitionStatistics counts successful result writes for a named transition.
type TransitionStatistics struct {
	TransitionSpec
	Count WindowCounts
}

// Statistics is an independent snapshot of a machine's in-memory execution metrics.
type Statistics struct {
	Nodes       []NodeStatistics
	Transitions []TransitionStatistics
}

type handlerOutcome struct {
	status string
	failed bool
}

type statisticsBucket struct {
	second             int64
	handlers           map[handlerOutcome]uint64
	transitions        map[transitionKey]uint64
	successNanoseconds map[string]uint64
}

type rollingStatistics struct {
	mu      sync.Mutex
	buckets [statisticsSeconds]statisticsBucket
}

func (s *rollingStatistics) bucket(second int64) *statisticsBucket {
	index := (second%statisticsSeconds + statisticsSeconds) % statisticsSeconds
	bucket := &s.buckets[index]
	if bucket.second != second {
		*bucket = statisticsBucket{second: second}
	}
	return bucket
}

func (s *rollingStatistics) recordHandler(status string, failed bool, duration time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bucket := s.bucket(time.Now().Unix())
	if bucket.handlers == nil {
		bucket.handlers = make(map[handlerOutcome]uint64)
	}
	bucket.handlers[handlerOutcome{status: status, failed: failed}]++
	if !failed {
		if bucket.successNanoseconds == nil {
			bucket.successNanoseconds = make(map[string]uint64)
		}
		bucket.successNanoseconds[status] += uint64(duration)
	}
}

func (s *rollingStatistics) recordTransition(status, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	bucket := s.bucket(time.Now().Unix())
	if bucket.transitions == nil {
		bucket.transitions = make(map[transitionKey]uint64)
	}
	bucket.transitions[transitionKey{status: status, name: name}]++
}

func addToWindows[K comparable](totals map[K]WindowCounts, bucket map[K]uint64, age int64) {
	for key, count := range bucket {
		total := totals[key]
		total.Minutes60 += count
		if age < 15*60 {
			total.Minutes15 += count
		}
		if age < 5*60 {
			total.Minutes5 += count
		}
		totals[key] = total
	}
}

func meanDuration(nanoseconds, count uint64) time.Duration {
	if count == 0 {
		return 0
	}
	return time.Duration(nanoseconds / count)
}

// Statistics returns rolling metrics for every registered handler and transition.
// Counts survive Stop and Start on the same machine and reset with a new machine.
// Handler counts reflect the returned error. Average durations include only
// time spent inside successful handler calls, grouped by completion time.
// A transition is counted only after
// its result is accepted by the task provider.
func (s *StateMachine) Statistics() Statistics {
	graph := s.Graph()
	handlers := make(map[handlerOutcome]WindowCounts)
	successNanoseconds := make(map[string]WindowCounts)
	transitions := make(map[transitionKey]WindowCounts)
	stats := &s.statistics
	stats.mu.Lock()
	now := time.Now().Unix()
	for i := range stats.buckets {
		bucket := &stats.buckets[i]
		age := now - bucket.second
		if age >= 0 && age < statisticsSeconds {
			addToWindows(handlers, bucket.handlers, age)
			addToWindows(successNanoseconds, bucket.successNanoseconds, age)
			addToWindows(transitions, bucket.transitions, age)
		}
	}
	stats.mu.Unlock()

	result := Statistics{
		Nodes:       make([]NodeStatistics, 0, len(graph.Nodes)),
		Transitions: make([]TransitionStatistics, 0, len(graph.Edges)),
	}
	for _, node := range graph.Nodes {
		if !node.Terminal {
			success := handlers[handlerOutcome{status: node.Status}]
			elapsed := successNanoseconds[node.Status]
			result.Nodes = append(result.Nodes, NodeStatistics{
				Status:  node.Status,
				Success: success,
				Errors:  handlers[handlerOutcome{status: node.Status, failed: true}],
				AverageSuccessDuration: WindowDurations{
					Minutes5:  meanDuration(elapsed.Minutes5, success.Minutes5),
					Minutes15: meanDuration(elapsed.Minutes15, success.Minutes15),
					Minutes60: meanDuration(elapsed.Minutes60, success.Minutes60),
				},
			})
		}
	}
	for _, edge := range graph.Edges {
		result.Transitions = append(result.Transitions, TransitionStatistics{
			TransitionSpec: edge,
			Count:          transitions[transitionKey{status: edge.FromStatus, name: edge.Name}],
		})
	}
	return result
}

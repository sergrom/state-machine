package statemachine

import "sort"

// Graph is a snapshot of a state machine's configured statuses and transitions.
type Graph struct {
	Nodes []GraphNode      `json:"nodes"`
	Edges []TransitionSpec `json:"edges"`
}

// GraphNode describes a task status. A terminal status has no registered handler.
type GraphNode struct {
	Status   string `json:"status"`
	Terminal bool   `json:"terminal"`
}

// Graph returns an independent snapshot sorted by status and transition name.
// Statuses referenced by transitions are included even before handlers are registered.
func (s *StateMachine) Graph() Graph {
	s.mu.Lock()
	defer s.mu.Unlock()

	statuses := make(map[string]struct{}, len(s.nodes))
	for status := range s.nodes {
		statuses[status] = struct{}{}
	}
	graph := Graph{Edges: make([]TransitionSpec, 0, len(s.transitions))}
	for key, destination := range s.transitions {
		statuses[key.status] = struct{}{}
		statuses[destination] = struct{}{}
		graph.Edges = append(graph.Edges, TransitionSpec{Name: key.name, FromStatus: key.status, ToStatus: destination})
	}
	graph.Nodes = make([]GraphNode, 0, len(statuses))
	for status := range statuses {
		graph.Nodes = append(graph.Nodes, GraphNode{Status: status, Terminal: s.nodes[status] == nil})
	}
	sort.Slice(graph.Nodes, func(i, j int) bool {
		return graph.Nodes[i].Status < graph.Nodes[j].Status
	})
	sort.Slice(graph.Edges, func(i, j int) bool {
		a, b := graph.Edges[i], graph.Edges[j]
		if a.FromStatus != b.FromStatus {
			return a.FromStatus < b.FromStatus
		}
		return a.Name < b.Name
	})
	return graph
}

package statemachine

import (
	"context"
	"reflect"
	"testing"
)

func TestGraphSnapshot(t *testing.T) {
	sm := NewStateMachine(nil)
	handler := func(context.Context, Task) (Transition, error) { return Transition{}, nil }
	if err := sm.AddNodes(NodeSpec{Name: "pending", Handler: handler}, NodeSpec{Name: "idle", Handler: handler}); err != nil {
		t.Fatal(err)
	}
	first := TransitionSpec{Name: "finish", FromStatus: "pending", ToStatus: "done"}
	second := TransitionSpec{Name: "retry", FromStatus: "pending", ToStatus: "pending"}
	if err := sm.AddTransitions(second, first); err != nil {
		t.Fatal(err)
	}
	want := Graph{
		Nodes: []GraphNode{{Status: "done", Terminal: true}, {Status: "idle"}, {Status: "pending"}},
		Edges: []TransitionSpec{first, second},
	}
	got := sm.Graph()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Graph() = %+v, want %+v", got, want)
	}
	got.Nodes[0].Status = "changed"
	got.Edges[0].ToStatus = "changed"
	if got := sm.Graph(); !reflect.DeepEqual(got, want) {
		t.Fatalf("editing a snapshot changed the machine: %+v", got)
	}
}

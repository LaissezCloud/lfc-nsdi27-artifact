package fsms

import (
	"reflect"
	"testing"
)

func TestSortedNodeNames(t *testing.T) {
	nodes := map[string]NodeInfo{"H100_0002": {}, "A100_0001": {}, "H100_0001": {}}
	want := []string{"A100_0001", "H100_0001", "H100_0002"}
	for i := 0; i < 100; i++ {
		if got := sortedNodeNames(nodes); !reflect.DeepEqual(got, want) {
			t.Fatalf("run %d = %v", i, got)
		}
	}
}

// Equal planner scores are ordered by name.
func TestSelectByLambdaTieBreakIsFixed(t *testing.T) {
	tput := map[string]float64{"X": 1, "Y": 1, "Z": 1}
	cost := map[string]float64{"X": 0.5, "Y": 0.5, "Z": 0.5}
	first, _, _ := SelectByLambda(tput, cost, 0.1, 2)
	if !reflect.DeepEqual(first, []string{"X", "Y"}) {
		t.Fatalf("tie order = %v, want [X Y]", first)
	}
	for i := 0; i < 200; i++ {
		got, _, _ := SelectByLambda(tput, cost, 0.1, 2)
		if !reflect.DeepEqual(got, first) {
			t.Fatalf("run %d chose %v, first run %v", i, got, first)
		}
	}
}

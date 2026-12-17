package policyadapter

import "testing"

func TestMaterialSequenceOnlyChangesWithMaterialState(t *testing.T) {
	source := &SnapshotSource{}
	first := source.NextSequence(struct{ Phase string }{"running"})
	second := source.NextSequence(struct{ Phase string }{"running"})
	third := source.NextSequence(struct{ Phase string }{"draining"})
	if first != 1 || second != first || third != 2 {
		t.Fatalf("unexpected sequence progression: %d %d %d", first, second, third)
	}
}

func TestNamespaceMetrics(t *testing.T) {
	got := NamespaceMetrics("batch", map[string]float64{"remaining_work": 3})
	if got["batch.remaining_work"] != 3 {
		t.Fatalf("unexpected metrics: %#v", got)
	}
}

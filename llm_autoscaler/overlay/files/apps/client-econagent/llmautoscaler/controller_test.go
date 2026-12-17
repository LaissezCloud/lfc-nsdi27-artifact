package llmautoscaler

import (
	"context"
	"errors"
	"testing"
)

type staticSource struct {
	snapshot Snapshot
	err      error
}

func (s staticSource) Snapshot(context.Context) (Snapshot, error) { return s.snapshot, s.err }

type staticClient struct {
	record DecisionRecord
	err    error
}

func (c staticClient) Decide(context.Context, Snapshot) (DecisionRecord, error) {
	return c.record, c.err
}

type countingExecutor struct{ calls int }

func (e *countingExecutor) ApplyMarketPlan(context.Context, MarketPlan) error { e.calls++; return nil }

func TestControllerFailureHoldsMarketState(t *testing.T) {
	snapshot, plan := validFixture()
	tests := []struct {
		name   string
		client staticClient
	}{
		{"model unavailable", staticClient{err: errors.New("unavailable")}},
		{"invalid output", staticClient{record: DecisionRecord{Plan: func() MarketPlan { p := plan; p.SnapshotSequence++; return p }()}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			executor := &countingExecutor{}
			controller := NewController(ControllerConfig{}, staticSource{snapshot: snapshot}, tt.client, executor)
			if err := controller.cycle(context.Background()); err == nil {
				t.Fatal("cycle unexpectedly succeeded")
			}
			if executor.calls != 0 {
				t.Fatalf("executor called %d times", executor.calls)
			}
		})
	}
}

func TestControllerAppliesValidatedPlan(t *testing.T) {
	snapshot, plan := validFixture()
	executor := &countingExecutor{}
	controller := NewController(ControllerConfig{}, staticSource{snapshot: snapshot}, staticClient{record: DecisionRecord{Plan: plan}}, executor)
	if err := controller.cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if executor.calls != 1 {
		t.Fatalf("executor called %d times", executor.calls)
	}
}

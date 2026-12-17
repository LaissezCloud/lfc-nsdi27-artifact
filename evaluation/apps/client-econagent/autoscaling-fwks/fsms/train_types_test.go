package fsms

import (
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

func TestParseTypeList(t *testing.T) {
	if parseTypeList("") != nil || parseTypeList(" , ") != nil {
		t.Fatal("empty list must mean no limit")
	}
	m := parseTypeList("H100, A100")
	if !m["H100"] || !m["A100"] || len(m) != 2 {
		t.Fatalf("got %v", m)
	}
}

func TestTrainResumesWhileGrowSettles(t *testing.T) {
	s := &FTTrainSimulator{deployedNodes: map[string]struct{}{"H100_0002": {}}, work2do: 26}
	s.epochRestartRequested = true
	s.checkpointDue = true
	s.resumeWhileGrowSettles()
	if s.epochRestartRequested || s.checkpointDue {
		t.Fatalf("restart/checkpoint still pending after the deployed nodes resumed: restart=%v checkpoint=%v", s.epochRestartRequested, s.checkpointDue)
	}
	idle := &FTTrainSimulator{deployedNodes: map[string]struct{}{}, work2do: 26, epochRestartRequested: true}
	idle.resumeWhileGrowSettles()
	if !idle.epochRestartRequested {
		t.Fatalf("no deployed node: the restart must stay pending")
	}
}

// The posted-price rule sees the run budget, as
// lfc bidding and the ledger do, not the per-epoch budget.
func TestTrainPostedBudgetIsTheRunBudget(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.initialBudget, s.epochsTotal = 38.35, 20 // 0.5x: run budget 767
	s.budget = 38.35
	s.ledger.spent = 100
	if got := s.RunBudgetLeft(); got != 667 {
		t.Fatalf("run budget left: want 667, got %.2f", got)
	}
	in := EA.PostedInputs{Useful: true, Budget: s.RunBudgetLeft(), HoldTicks: s.RunHoldTicks(EA.NodeSpec{NodeType: "H100"})}
	if _, ok := EA.PostedPriceDecision(1.43, "GROW", in, 0); !ok {
		t.Fatal("run budget pays an H100 at list: accept")
	}
}

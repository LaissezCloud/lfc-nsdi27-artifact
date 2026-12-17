package llmautoscaler

import (
	"strings"
	"testing"
	"time"
)

func validFixture() (Snapshot, MarketPlan) {
	snapshot := Snapshot{Sequence: 7, ObservedAt: time.Now(), Workload: WorkloadView{Profile: "batch", Phase: "running"},
		Budget:   BudgetEnvelope{Kind: BudgetTotal, Remaining: 100, CurrentSpendRate: 2, MaxSpendRate: 10, RemainingHorizonTicks: 10, MaxAdditionalCommitment: 8, Currency: "credits"},
		Nodes:    []NodeView{{ID: "A100_1", Type: "A100", Ready: true, CheckpointSafe: true, UnitSpendRate: 2}},
		Profiles: []PerformanceProfile{{NodeType: "A100"}, {NodeType: "H100"}}, MinNodes: 0, MaxNodes: 4}
	plan := MarketPlan{DecisionID: "d-1", SnapshotSequence: 7,
		DesiredBids: []DesiredBid{{Selector: ResourceSelector{Type: "H100", Topology: map[string]string{"locality": "Anywhere"}}, Count: 1, UnitPrice: 3, Currency: "credits"}},
		SellNodeIDs: []string{"A100_1"}, Rationale: "replace slow node", Diagnostics: map[string]float64{}}
	return snapshot, plan
}

func TestValidatePlanAcceptsAffordableReplacement(t *testing.T) {
	s, p := validFixture()
	if err := ValidatePlan(s, p, ValidationConfig{MinBidPrice: 0.01}); err != nil {
		t.Fatal(err)
	}
}

func TestValidatePlanRejectsSafetyFailures(t *testing.T) {
	tests := []struct {
		name, want string
		mutate     func(*Snapshot, *MarketPlan)
	}{
		{"stale", "stale", func(_ *Snapshot, p *MarketPlan) { p.SnapshotSequence++ }},
		{"unknown type", "unknown resource", func(_ *Snapshot, p *MarketPlan) { p.DesiredBids[0].Selector.Type = "B200" }},
		{"unheld sell", "unheld", func(_ *Snapshot, p *MarketPlan) { p.SellNodeIDs = []string{"missing"} }},
		{"protected", "not safe", func(s *Snapshot, _ *MarketPlan) { s.Nodes[0].Protected = true }},
		{"checkpoint", "not safe", func(s *Snapshot, _ *MarketPlan) { s.Nodes[0].CheckpointSafe = false }},
		{"overspend", "projected", func(s *Snapshot, p *MarketPlan) {
			s.Budget.MaxSpendRate = 4
			p.DesiredBids[0].UnitPrice = 5
			s.Budget.MaxAdditionalCommitment = 8
		}},
		{"too many", "outside", func(s *Snapshot, p *MarketPlan) { s.MaxNodes = 1; p.SellNodeIDs = []string{} }},
		{"low price", "below min_bid", func(_ *Snapshot, p *MarketPlan) { p.DesiredBids[0].UnitPrice = 0 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, p := validFixture()
			tt.mutate(&s, &p)
			err := ValidatePlan(s, p, ValidationConfig{MinBidPrice: 0.01})
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("got %v, want %q", err, tt.want)
			}
		})
	}
}

func TestFrozenToolsAreStable(t *testing.T) {
	s, _ := validFixture()
	tools := NewFrozenTools(s)
	before, err := tools.Call("get_budget", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.Budget.Remaining = 0
	after, err := tools.Call("get_budget", nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("frozen tool changed: %s != %s", before, after)
	}
	if _, err := tools.Call("shell", nil); err == nil {
		t.Fatal("unknown tool was accepted")
	}
}

func TestBudgetKindsEnforceTheirEnvelope(t *testing.T) {
	s, p := validFixture()
	p.SellNodeIDs = []string{}
	p.DesiredBids[0].UnitPrice = 9
	s.MaxNodes = 5
	s.Budget.Kind = BudgetRate
	s.Budget.MaxSpendRate = 10
	s.Budget.MaxAdditionalCommitment = 10
	if err := ValidatePlan(s, p, ValidationConfig{}); err == nil || !strings.Contains(err.Error(), "spend rate") {
		t.Fatalf("rate budget got %v", err)
	}

	s.Budget.Kind = BudgetEpoch
	s.Budget.MaxSpendRate = 0
	s.Budget.Remaining = 50
	s.Budget.RemainingHorizonTicks = 10
	if err := ValidatePlan(s, p, ValidationConfig{}); err == nil || !strings.Contains(err.Error(), "projected cost") {
		t.Fatalf("epoch budget got %v", err)
	}
}

func TestBudgetHorizonModes(t *testing.T) {
	// A realistic batch start: 1500 budget, 300-tick deadline, 120 work left,
	// one H100 (throughput 1) bid at 12/tick.
	s := Snapshot{Sequence: 1, Workload: WorkloadView{Profile: "batch", Phase: "running", Metrics: map[string]float64{"batch.remaining_work": 120}},
		Budget:   BudgetEnvelope{Kind: BudgetTotal, Remaining: 1500, RemainingHorizonTicks: 300, MaxAdditionalCommitment: 5, Currency: "credits"},
		Profiles: []PerformanceProfile{{NodeType: "H100", Metrics: map[string]float64{"throughput_per_tick": 1}}}, MaxNodes: 4}
	plan := func(price float64) MarketPlan {
		return MarketPlan{DecisionID: "d", SnapshotSequence: 1, DesiredBids: []DesiredBid{{Selector: ResourceSelector{Type: "H100"}, Count: 1, UnitPrice: price, Currency: "credits"}},
			SellNodeIDs: []string{}, Rationale: "grow", Diagnostics: map[string]float64{}}
	}
	if err := ValidatePlan(s, plan(12), ValidationConfig{}); err == nil {
		t.Fatal("deadline horizon unexpectedly accepted a 12/tick bid against a 5/tick commitment cap")
	}
	if err := ValidatePlan(s, plan(12), ValidationConfig{BudgetHorizon: HorizonCompletion}); err != nil {
		t.Fatalf("completion horizon rejected an affordable plan (120 ticks * 12 = 1440): %v", err)
	}
	if err := ValidatePlan(s, plan(13), ValidationConfig{BudgetHorizon: HorizonCompletion}); err == nil || !strings.Contains(err.Error(), "projected cost") {
		t.Fatalf("completion horizon accepted 120 ticks * 13 = 1560 > 1500: %v", err)
	}
	if err := ValidatePlan(s, plan(100), ValidationConfig{BudgetHorizon: HorizonOff}); err != nil {
		t.Fatalf("off horizon rejected a plan: %v", err)
	}
	rate := s
	rate.Budget = BudgetEnvelope{Kind: BudgetRate, Remaining: 10, MaxSpendRate: 10, MaxAdditionalCommitment: 10, Currency: "credits"}
	if err := ValidatePlan(rate, plan(11), ValidationConfig{BudgetHorizon: HorizonOff}); err == nil {
		t.Fatal("rate budget must be enforced regardless of horizon mode")
	}
}

func TestValidatePlanRejectsSelfTrade(t *testing.T) {
	s, p := validFixture()
	p.DesiredBids[0].Selector.Type = "A100" // selling A100_1 while bidding for A100
	if err := ValidatePlan(s, p, ValidationConfig{}); err == nil || !strings.Contains(err.Error(), "trades with yourself") {
		t.Fatalf("self-trade accepted: %v", err)
	}
}

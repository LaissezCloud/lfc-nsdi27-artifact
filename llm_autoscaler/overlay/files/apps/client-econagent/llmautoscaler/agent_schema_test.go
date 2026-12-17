package llmautoscaler

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestAgentPlanSchemaReflectsWindow(t *testing.T) {
	f := frameFixture() // max_nodes 4, one held sellable A100, max_bid 50
	props := AgentPlanSchema(f)["properties"].(map[string]any)
	buy := props["buy"].(map[string]any)
	if buy["maxItems"] != 3 {
		t.Fatalf("buy maxItems should be max_nodes - held = 3: %v", buy["maxItems"])
	}
	node := buy["items"].(map[string]any)["properties"].(map[string]any)
	if got := node["type"].(map[string]any)["enum"].([]string); len(got) != 2 {
		t.Fatalf("node type enum: %v", got)
	}
	if node["unit_price"].(map[string]any)["maximum"] != 50.0 || node["unit_price"].(map[string]any)["minimum"] != 0.01 {
		t.Fatalf("price bounds: %v", node["unit_price"])
	}
	if sells := props["sell_node_ids"].(map[string]any)["items"].(map[string]any)["enum"].([]string); len(sells) != 1 || sells[0] != "A100_1" {
		t.Fatalf("sellable enum: %v", sells)
	}
	for _, owned := range []string{"decision_id", "snapshot_sequence", "diagnostics", "desired_bids"} {
		if _, ok := props[owned]; ok {
			t.Fatalf("schema offers %q", owned)
		}
	}
	f.Snapshot.Nodes[0].CheckpointSafe = false
	f.Snapshot.MaxNodes = 1
	props = AgentPlanSchema(f)["properties"].(map[string]any)
	if props["buy"].(map[string]any)["maxItems"] != 0 || props["sell_node_ids"].(map[string]any)["maxItems"] != 0 {
		t.Fatalf("full cluster with nothing sellable must allow neither buys nor sells: %v", props)
	}
	if _, err := json.Marshal(AgentTools(f)); err != nil {
		t.Fatal(err)
	}
}

func TestBuyListBecomesGroupedBids(t *testing.T) {
	frame := frameFixture()
	frame.Snapshot.MaxNodes = 8
	frame.Snapshot.Budget.MaxAdditionalCommitment, frame.Snapshot.Budget.MaxSpendRate = 100, 100
	args := `{"buy":[{"type":"H100","unit_price":3},{"type":"H100","unit_price":3},{"type":"A100","unit_price":2}],"sell_node_ids":[],"rationale":"grow"}`
	store := NewTelemetryStore(4)
	poster := &countingPoster{}
	rec := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch"}, store, &scriptedModel{tool: "submit_market_plan", args: args}, poster).
		DecideOnce(context.Background(), store.Add(time.Now(), frame))
	if rec.Outcome != PlanApplied || len(poster.plans) != 1 {
		t.Fatalf("outcome=%s detail=%q", rec.Outcome, rec.Detail)
	}
	counts := map[string]int{}
	for _, b := range poster.plans[0].DesiredBids {
		counts[b.Selector.Type] += b.Count
	}
	if len(poster.plans[0].DesiredBids) != 2 || counts["H100"] != 2 || counts["A100"] != 1 {
		t.Fatalf("buy list not grouped into bids: %+v", poster.plans[0].DesiredBids)
	}
}

func TestAgentCompletesMinimalPlan(t *testing.T) {
	frame := frameFixture()
	minimal := `{"buy":[{"type":"H100","unit_price":3}],"sell_node_ids":["A100_1"],"rationale":"swap to faster node"}`
	store := NewTelemetryStore(4)
	poster := &countingPoster{}
	rec := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch"}, store, &scriptedModel{tool: "submit_market_plan", args: minimal}, poster).
		DecideOnce(context.Background(), store.Add(time.Now(), frame))
	if rec.Outcome != PlanApplied || len(poster.plans) != 1 {
		t.Fatalf("outcome=%s detail=%q", rec.Outcome, rec.Detail)
	}
	b := poster.plans[0].DesiredBids[0]
	if b.Currency != "credits" || b.Selector.Topology["locality"] != "Anywhere" || poster.plans[0].Diagnostics == nil {
		t.Fatalf("agent-owned fields not completed: %+v", poster.plans[0])
	}
	d := NewWindowDigest(Window{Frame: frame})
	if len(d.OpenBids) != 1 || d.OpenBids[0].MarketBestAsk != 4 {
		t.Fatalf("open bid group should carry the market best ask: %+v", d.OpenBids)
	}
}

func TestBuySchemaCapsButDoesNotForceNodeTarget(t *testing.T) {
	f := frameFixture()
	f.Snapshot.Nodes = nil
	f.Snapshot.MinNodes, f.Snapshot.MaxNodes = 4, 64
	buy := AgentPlanSchema(f)["properties"].(map[string]any)["buy"].(map[string]any)
	if _, forced := buy["minItems"]; forced || buy["maxItems"] != MaxBuyEntries {
		t.Fatalf("min_nodes must be a target, not a minimum per plan: %v", buy)
	}
	_, plan := validFixture()
	plan.SellNodeIDs = []string{}
	if err := ValidatePlan(f.Snapshot, plan, ValidationConfig{}); err != nil {
		t.Fatalf("buying 1 node below a min_nodes target of 4 must be valid: %v", err)
	}
	s, sell := validFixture()
	s.MinNodes = 1
	sell.DesiredBids = []DesiredBid{}
	if err := ValidatePlan(s, sell, ValidationConfig{}); err == nil {
		t.Fatal("selling below min_nodes must be rejected")
	}
}

func TestAnnotateWindowWarnsAboutUnfilledBids(t *testing.T) {
	older := WindowDigest{Tick: 5, OpenBids: []OpenBidGroup{{NodeType: "H100", Price: 2, Count: 4, MarketBestAsk: 2}}}
	mid := WindowDigest{Tick: 12, OpenBids: older.OpenBids}
	current := WindowDigest{Tick: 20, OpenBids: []OpenBidGroup{{NodeType: "H100", Price: 2, Count: 4, MarketBestAsk: 2}, {NodeType: "A100", Price: 0.01, Count: 1, MarketBestAsk: 0.5}}}
	AnnotateWindow(&current, []WindowDigest{{Tick: 1}, older, mid})
	if current.OpenBids[0].UnfilledForTicks != 15 || current.OpenBids[1].UnfilledForTicks != 0 {
		t.Fatalf("unfilled ticks: %+v", current.OpenBids)
	}
	if len(current.Warnings) != 2 {
		t.Fatalf("expected an unfilled-too-long and a below-ask warning: %v", current.Warnings)
	}
}

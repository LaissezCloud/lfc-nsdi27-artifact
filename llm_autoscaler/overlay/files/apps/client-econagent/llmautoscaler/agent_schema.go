package llmautoscaler

import "sort"

// AgentTools returns the tools offered for one decision. The plan schema is
// generated from the window so that constrained decoding can only produce
// node types the market lists, per-bid counts within the node limit, prices
// within the bid limits, and sells of nodes that are sellable now. Limits that
// span entries (the total node count, budgets) are still checked by
// ValidatePlan. Fields the agent owns (decision id, snapshot sequence,
// currency, diagnostics) are not generated, which also keeps outputs short.
// When a plan is required (the workload is blocked on it), holding is not an
// option.
func AgentTools(f TelemetryFrame) []map[string]any {
	submit := map[string]any{"type": "function", "function": map[string]any{
		"name":        "submit_market_plan",
		"description": "Replace the market state with this complete plan. buy lists every node you want a bid for, one entry per node (open bids not listed again with the same type, locality and price are cancelled). sell_node_ids lists exact held nodes to sell now; unlisted holdings are kept.",
		"parameters":  AgentPlanSchema(f),
	}}
	if f.PlanAckPending {
		return []map[string]any{submit}
	}
	hold := map[string]any{"type": "function", "function": map[string]any{
		"name":        "hold",
		"description": "Keep the current holdings and open bids unchanged for this window.",
		"parameters": map[string]any{"type": "object", "additionalProperties": false, "required": []string{"reason"},
			"properties": map[string]any{"reason": map[string]any{"type": "string", "maxLength": 120}}},
	}}
	return []map[string]any{hold, submit}
}

// AgentPlanSchema is the per-window JSON schema for submit_market_plan.
//
// Bids are expressed as a "buy" list with one entry per node rather than
// entries with counts: the node limit then becomes the list's maxItems, which
// constrained decoding enforces, instead of a sum across entries, which it
// cannot (small models reliably overshoot such sums).
func AgentPlanSchema(f TelemetryFrame) map[string]any {
	s := f.Snapshot
	types := []string{}
	for _, p := range s.Profiles {
		types = append(types, p.NodeType)
	}
	sort.Strings(types)
	maxNew := s.MaxNodes - len(s.Nodes)
	if maxNew < 0 {
		maxNew = 0
	}
	sellable := []string{}
	held := []string{}
	for _, n := range s.Nodes {
		held = append(held, n.ID)
		if !n.Protected && !n.Integrating && !n.Draining && n.CheckpointSafe {
			sellable = append(sellable, n.ID)
		}
	}
	price := map[string]any{"type": "number", "minimum": max(f.MinBid, 0.01)}
	if f.MaxBid > 0 {
		price["maximum"] = f.MaxBid
	}
	topology := map[string]any{"type": "object", "additionalProperties": false, "properties": map[string]any{
		"locality": map[string]any{"type": "string", "enum": []string{"Anywhere", "ScaleOut", "ScaleUp", "SameSocket", "SameNUMA"}},
	}}
	if len(held) > 0 {
		topology["properties"].(map[string]any)["rel_to"] = map[string]any{"type": "string", "enum": held}
	}
	node := map[string]any{"type": "object", "additionalProperties": false, "required": []string{"type", "unit_price"},
		"properties": map[string]any{
			"type":       map[string]any{"type": "string", "enum": types},
			"unit_price": price,
			"topology":   topology,
		}}
	sells := map[string]any{"type": "array", "uniqueItems": true, "items": map[string]any{"type": "string", "enum": sellable}}
	if len(sellable) == 0 {
		sells = map[string]any{"type": "array", "maxItems": 0, "items": map[string]any{"type": "string"}}
	}
	return map[string]any{"type": "object", "additionalProperties": false, "required": []string{"buy", "sell_node_ids", "rationale"},
		"properties": map[string]any{
			"buy":           buyArraySchema(node, maxNew),
			"sell_node_ids": sells,
			"rationale":     map[string]any{"type": "string", "maxLength": 120},
		}}
}

// MaxBuyEntries bounds one decision's buy list so the tool call always fits
// the completion budget (a 64-node ceiling would otherwise let lists run out of
// tokens mid-way). Larger clusters are reached over successive decisions.
const MaxBuyEntries = 16

func buyArraySchema(node map[string]any, maxNew int) map[string]any {
	return map[string]any{"type": "array", "items": node, "maxItems": min(maxNew, MaxBuyEntries)}
}

// buyItem is one node the plan wants a bid for.
type buyItem struct {
	Type      string            `json:"type"`
	UnitPrice float64           `json:"unit_price"`
	Topology  map[string]string `json:"topology,omitempty"`
}

// agentPlanArgs is what the model emits. The legacy desired_bids form (and
// the agent-owned fields) are still accepted so older transcripts and fakes decode.
type agentPlanArgs struct {
	Buy              []buyItem          `json:"buy"`
	DesiredBids      []DesiredBid       `json:"desired_bids"`
	SellNodeIDs      []string           `json:"sell_node_ids"`
	Rationale        string             `json:"rationale"`
	DecisionID       string             `json:"decision_id"`
	SnapshotSequence uint64             `json:"snapshot_sequence"`
	Diagnostics      map[string]float64 `json:"diagnostics"`
}

func decodeAgentPlan(raw string) (MarketPlan, error) {
	var args agentPlanArgs
	if err := decodeStrict(raw, &args); err != nil {
		return MarketPlan{}, err
	}
	plan := MarketPlan{DesiredBids: args.DesiredBids, SellNodeIDs: args.SellNodeIDs, Rationale: args.Rationale, Diagnostics: args.Diagnostics}
	for _, item := range args.Buy {
		plan.DesiredBids = append(plan.DesiredBids, DesiredBid{Selector: ResourceSelector{Type: item.Type, Topology: item.Topology}, Count: 1, UnitPrice: item.UnitPrice})
	}
	return plan, nil
}

// completeAgentPlan fills the fields the agent owns.
func completeAgentPlan(plan *MarketPlan, f TelemetryFrame) {
	if plan.Diagnostics == nil {
		plan.Diagnostics = map[string]float64{}
	}
	if plan.SellNodeIDs == nil {
		plan.SellNodeIDs = []string{}
	}
	if plan.DesiredBids == nil {
		plan.DesiredBids = []DesiredBid{}
	}
	for i := range plan.DesiredBids {
		b := &plan.DesiredBids[i]
		if b.Currency == "" {
			b.Currency = f.Snapshot.Budget.Currency
		}
		if b.Selector.Topology == nil {
			b.Selector.Topology = map[string]string{}
		}
		if b.Selector.Topology["locality"] == "" {
			b.Selector.Topology["locality"] = "Anywhere"
		}
	}
}

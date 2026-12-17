package llmautoscaler

import (
	"fmt"
	"math"
	"sort"
)

// ConfigBlock is the static part of the agent's context: what the workload is
// configured to achieve and the limits the plan is validated against.
type ConfigBlock struct {
	App        string             `json:"app"`
	Profile    string             `json:"profile"`
	BudgetKind BudgetKind         `json:"budget_kind"`
	Currency   string             `json:"currency"`
	Config     map[string]float64 `json:"config"`
	Limits     map[string]float64 `json:"limits"`
	// BudgetHorizon says how total/epoch budgets are enforced on plans.
	BudgetHorizon string           `json:"budget_horizon"`
	NodeTypes     []NodeTypeDigest `json:"node_types"`
}

type NodeTypeDigest struct {
	NodeType          string  `json:"node_type"`
	ThroughputPerTick float64 `json:"throughput_per_tick"`
	ColdStartTicks    float64 `json:"cold_start_ticks"`
}

// WindowDigest is the compact per-window view given to the model.
type WindowDigest struct {
	Window           uint64             `json:"window"`
	SnapshotSequence uint64             `json:"snapshot_sequence"`
	Tick             int                `json:"tick"`
	Phase            string             `json:"phase"`
	PlanRequiredNow  bool               `json:"plan_required_now,omitempty"`
	Budget           map[string]float64 `json:"budget"`
	Metrics          map[string]float64 `json:"metrics"`
	Derived          map[string]float64 `json:"derived"`
	// AffordableAtMarket: per node type, the most new nodes of that type (alone)
	// a plan could buy at the current market price and still pass the budget
	// checks. Arithmetic only; it says nothing about whether buying is wise.
	AffordableAtMarket map[string]int `json:"affordable_new_nodes_at_market,omitempty"`
	// Warnings are deterministic observations the model tends to miss
	// (e.g. bids that cannot fill). Filled in by AnnotateWindow.
	Warnings []string        `json:"warnings,omitempty"`
	Holdings []HoldingDigest `json:"holdings"`
	OpenBids []OpenBidGroup  `json:"open_bids"`
	Market   []QuoteDigest   `json:"market"`
}

// OpenBidGroup is a set of identical open bids. To keep them, repeat one
// desired_bids entry with this node_type, locality, price and count.
type OpenBidGroup struct {
	NodeType string  `json:"node_type"`
	Locality string  `json:"locality,omitempty"`
	RelTo    string  `json:"rel_to,omitempty"`
	Price    float64 `json:"price"`
	Count    int     `json:"count"`
	// MarketBestAsk is the current lowest ask for this node type (0 = none);
	// a bid well below it is unlikely to fill.
	MarketBestAsk float64 `json:"market_best_ask"`
	MarketBestBid float64 `json:"market_best_bid"`
	// UnfilledForTicks: how long these bids have been open without filling.
	UnfilledForTicks int `json:"unfilled_for_ticks"`
}

type HoldingDigest struct {
	NodeID        string            `json:"node_id"`
	NodeType      string            `json:"node_type"`
	SpendRate     float64           `json:"spend_rate"`
	SellableNow   bool              `json:"sellable_now"`
	NotSellableBy string            `json:"not_sellable_because,omitempty"`
	Topology      map[string]string `json:"topology,omitempty"`
}

type QuoteDigest struct {
	// BestBidIsYours: the best bid equals one of this workload's own open bids,
	// so it says nothing about competing demand.
	BestBidIsYours     bool    `json:"best_bid_is_yours,omitempty"`
	NodeType           string  `json:"node_type"`
	Locality           string  `json:"locality,omitempty"`
	BestBid            float64 `json:"best_bid"`
	BestAsk            float64 `json:"best_ask"`
	AskPerThroughput   float64 `json:"ask_per_unit_throughput,omitempty"`
	ThroughputPerTick  float64 `json:"throughput_per_tick"`
	MarketHasNoSellers bool    `json:"no_ask,omitempty"`
}

func NewConfigBlock(f TelemetryFrame) ConfigBlock {
	s := f.Snapshot
	block := ConfigBlock{App: f.App, Profile: f.Profile, BudgetKind: s.Budget.Kind, Currency: s.Budget.Currency, Config: f.Config,
		Limits:        map[string]float64{"min_nodes": float64(s.MinNodes), "max_nodes": float64(s.MaxNodes), "min_bid": f.MinBid, "max_bid": f.MaxBid},
		BudgetHorizon: horizonName(f.BudgetHorizon)}
	for _, p := range s.Profiles {
		block.NodeTypes = append(block.NodeTypes, NodeTypeDigest{NodeType: p.NodeType, ThroughputPerTick: p.Metrics["throughput_per_tick"], ColdStartTicks: p.ColdStartTicks})
	}
	return block
}

func NewWindowDigest(w Window) WindowDigest {
	f := w.Frame
	s := f.Snapshot
	d := WindowDigest{Window: w.Seq, SnapshotSequence: s.Sequence, Tick: f.Tick, Phase: s.Workload.Phase, PlanRequiredNow: f.PlanAckPending,
		Budget: map[string]float64{"remaining": round3(s.Budget.Remaining), "current_spend_rate": round3(s.Budget.CurrentSpendRate),
			"max_spend_rate": round3(s.Budget.MaxSpendRate), "remaining_horizon_ticks": float64(s.Budget.RemainingHorizonTicks),
			"max_additional_commitment": round3(s.Budget.MaxAdditionalCommitment)},
		Metrics: roundMap(f.Metrics), Holdings: []HoldingDigest{}, OpenBids: groupOpenBids(f.OpenBids, s.Market), Market: []QuoteDigest{}}
	throughput := map[string]float64{}
	for _, p := range s.Profiles {
		throughput[p.NodeType] = p.Metrics["throughput_per_tick"]
	}
	sellable := 0
	for _, n := range s.Nodes {
		h := HoldingDigest{NodeID: n.ID, NodeType: n.Type, SpendRate: round3(n.UnitSpendRate), SellableNow: true, Topology: n.Topology}
		switch {
		case n.Protected:
			h.SellableNow, h.NotSellableBy = false, "protected"
		case n.Integrating:
			h.SellableNow, h.NotSellableBy = false, "integrating"
		case n.Draining:
			h.SellableNow, h.NotSellableBy = false, "already_draining"
		case !n.CheckpointSafe:
			h.SellableNow, h.NotSellableBy = false, "not_checkpoint_safe"
		}
		if h.SellableNow {
			sellable++
		}
		d.Holdings = append(d.Holdings, h)
	}
	for _, q := range s.Market {
		qd := QuoteDigest{NodeType: q.NodeType, Locality: q.Locality, BestBid: round3(q.BestBid), BestAsk: round3(q.BestAsk), ThroughputPerTick: throughput[q.NodeType]}
		for _, b := range f.OpenBids {
			if b.NodeType == q.NodeType && q.BestBid > 0 && math.Abs(b.Price-q.BestBid) < 1e-9 {
				qd.BestBidIsYours = true
			}
		}
		if q.BestAsk <= 0 {
			qd.MarketHasNoSellers = true
		} else if tp := throughput[q.NodeType]; tp > 0 {
			qd.AskPerThroughput = round3(q.BestAsk / tp)
		}
		d.Market = append(d.Market, qd)
	}
	sort.Slice(d.Market, func(i, j int) bool { return d.Market[i].NodeType < d.Market[j].NodeType })

	m := f.Metrics
	derived := map[string]float64{
		"held_nodes":     float64(len(s.Nodes)),
		"sellable_nodes": float64(sellable),
		"open_bids":      float64(len(f.OpenBids)),
		// Upper bound on the SUM of count over all desired_bids: kept open bids
		// count too, because desired_bids replaces them.
		"max_total_new_nodes": math.Max(0, float64(s.MaxNodes-len(s.Nodes))),
	}
	if s.Budget.MaxSpendRate > 0 {
		derived["spend_rate_headroom"] = math.Max(0, s.Budget.MaxSpendRate-s.Budget.CurrentSpendRate)
	}
	spend := s.Budget.CurrentSpendRate
	switch f.Profile {
	case "batch":
		required := m["remaining_work"] / math.Max(m["deadline_ticks"], 1)
		committed := m["committed_throughput"]
		derived["required_throughput"] = required
		derived["throughput_gap"] = required - committed
		derived["on_track"] = boolValue(committed >= required)
		derived["ticks_to_finish_at_committed"] = ratioOrNA(m["remaining_work"], committed)
		derived["budget_runway_ticks"] = ratioOrNA(s.Budget.Remaining, spend)
		if committed > 0 {
			derived["projected_cost_to_finish"] = spend * m["remaining_work"] / committed
		}
	case "infer":
		derived["throughput_gap"] = m["required_throughput"] - m["current_throughput"]
		derived["within_target_fraction"] = m["within_target_fraction"]
	case "train":
		current := m["current_throughput"]
		derived["throughput_gap_to_target"] = m["target_throughput"] - current
		derived["ticks_left_in_epoch"] = ratioOrNA(m["remaining_epoch_work"], current)
		derived["budget_runway_ticks"] = ratioOrNA(s.Budget.Remaining, spend)
		derived["sell_window_open"] = boolValue(sellable > 0)
		derived["plan_required_now"] = boolValue(f.PlanAckPending)
	}
	d.Derived = roundMap(derived)
	d.AffordableAtMarket = affordableAtMarket(f)
	return d
}

// ratioOrNA returns -1 when the denominator is zero, so "infinite" is explicit.
func ratioOrNA(num, den float64) float64 {
	if den <= 0 {
		return -1
	}
	return num / den
}

func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

func roundMap(in map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(in))
	for k, v := range in {
		out[k] = round3(v)
	}
	return out
}

func groupOpenBids(bids []OpenBid, market []MarketView) []OpenBidGroup {
	ask, bid := map[string]float64{}, map[string]float64{}
	for _, q := range market {
		ask[q.NodeType], bid[q.NodeType] = round3(q.BestAsk), round3(q.BestBid)
	}
	groups := []OpenBidGroup{}
	index := map[OpenBidGroup]int{}
	for _, b := range bids {
		key := OpenBidGroup{NodeType: b.NodeType, Locality: b.Locality, RelTo: b.RelTo, Price: b.Price}
		if i, ok := index[key]; ok {
			groups[i].Count++
			continue
		}
		index[key] = len(groups)
		group := key
		group.Count, group.MarketBestAsk, group.MarketBestBid = 1, ask[b.NodeType], bid[b.NodeType]
		groups = append(groups, group)
	}
	return groups
}

// affordableAtMarket runs the workload's own budget validation on "buy k nodes
// of type T at T's market price" and reports the largest k that passes.
func affordableAtMarket(f TelemetryFrame) map[string]int {
	s := f.Snapshot
	maxNew := min(max(s.MaxNodes-len(s.Nodes), 0), MaxBuyEntries)
	if maxNew == 0 {
		return nil
	}
	probe := s
	probe.MinNodes = 0 // only the budget is being asked about
	cfg := f.Validation()
	out := map[string]int{}
	for _, q := range s.Market {
		price := math.Max(q.BestBid, q.BestAsk)
		if price <= 0 {
			continue
		}
		price = math.Max(price, math.Max(f.MinBid, 0.01))
		if f.MaxBid > 0 && price > f.MaxBid {
			out[q.NodeType] = 0
			continue
		}
		out[q.NodeType] = 0
		for k := maxNew; k >= 1; k-- {
			plan := MarketPlan{DecisionID: "probe", SnapshotSequence: s.Sequence, SellNodeIDs: []string{}, Rationale: "probe", Diagnostics: map[string]float64{},
				DesiredBids: []DesiredBid{{Selector: ResourceSelector{Type: q.NodeType, Topology: map[string]string{"locality": "Anywhere"}}, Count: k, UnitPrice: price, Currency: s.Budget.Currency}}}
			if ValidatePlan(probe, plan, cfg) == nil {
				out[q.NodeType] = k
				break
			}
		}
	}
	return out
}

// UnfilledWarnTicks is how long bids may stay open before the window warns.
const UnfilledWarnTicks = 10

// AnnotateWindow adds history-dependent facts to the current digest: how long
// each open bid group has gone unfilled (walking back through earlier windows,
// oldest first in earlier, until one without it) and warnings about bids that
// cannot or did not fill.
func AnnotateWindow(current *WindowDigest, earlier []WindowDigest) {
	key := func(g OpenBidGroup) string {
		return fmt.Sprintf("%s|%s|%s|%.9f", g.NodeType, g.Locality, g.RelTo, g.Price)
	}
	for i := range current.OpenBids {
		g := &current.OpenBids[i]
		first := current.Tick
		for j := len(earlier) - 1; j >= 0; j-- {
			found := false
			for _, prev := range earlier[j].OpenBids {
				if key(prev) == key(*g) {
					found = true
					break
				}
			}
			if !found {
				break
			}
			first = earlier[j].Tick
		}
		g.UnfilledForTicks = current.Tick - first
		switch {
		case g.MarketBestAsk > 0 && g.Price < g.MarketBestAsk:
			current.Warnings = append(current.Warnings, fmt.Sprintf("your %d open %s bids at %g are below the best ask %g and will not fill", g.Count, g.NodeType, g.Price, g.MarketBestAsk))
		case g.UnfilledForTicks >= UnfilledWarnTicks:
			current.Warnings = append(current.Warnings, fmt.Sprintf("your %d open %s bids at %g have not filled for %d ticks: that capacity is taken; consider fewer nodes, another node type, or a higher price", g.Count, g.NodeType, g.Price, g.UnfilledForTicks))
		}
	}
}

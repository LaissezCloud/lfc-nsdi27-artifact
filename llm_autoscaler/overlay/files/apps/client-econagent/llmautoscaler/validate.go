package llmautoscaler

import (
	"errors"
	"fmt"
	"math"
	"strings"
)

type ValidationConfig struct {
	MinBidPrice float64
	MaxBidPrice float64
	// BudgetHorizon selects how total/epoch budgets are enforced. Rate budgets
	// always enforce max_spend_rate.
	BudgetHorizon BudgetHorizon
}

// BudgetHorizon is the period over which projected spend must fit the budget.
type BudgetHorizon string

const (
	// HorizonDeadline projects spend over the whole remaining horizon and caps
	// new commitment at budget/horizon per tick.
	HorizonDeadline BudgetHorizon = ""
	// HorizonCompletion projects spend only until the remaining work would be
	// done at the plan's throughput (bounded by the horizon).
	HorizonCompletion BudgetHorizon = "completion"
	// HorizonOff enforces no total/epoch budget check; exhausting the budget is
	// left to the workload, as for the handwritten autoscalers.
	HorizonOff BudgetHorizon = "off"
)

func ParseBudgetHorizon(raw string) (BudgetHorizon, error) {
	switch h := BudgetHorizon(raw); h {
	case HorizonCompletion, HorizonOff:
		return h, nil
	case "deadline":
		return HorizonDeadline, nil
	}
	return "", fmt.Errorf("unknown budget horizon %q (want deadline, completion, or off)", raw)
}

func ValidatePlan(snapshot Snapshot, plan MarketPlan, cfg ValidationConfig) error {
	if plan.DecisionID == "" {
		return errors.New("decision_id is required")
	}
	if len(plan.DecisionID) > 128 {
		return errors.New("decision_id is too long")
	}
	if len(plan.Rationale) > 1024 {
		return errors.New("rationale is too long")
	}
	if strings.TrimSpace(plan.Rationale) == "" {
		return errors.New("rationale is required")
	}
	if plan.DesiredBids == nil || plan.SellNodeIDs == nil || plan.Diagnostics == nil {
		return errors.New("desired_bids, sell_node_ids, and diagnostics are required")
	}
	if plan.SnapshotSequence != snapshot.Sequence {
		return fmt.Errorf("stale plan: snapshot=%d plan=%d", snapshot.Sequence, plan.SnapshotSequence)
	}
	if cfg.MinBidPrice <= 0 {
		cfg.MinBidPrice = 0.01
	}
	knownTypes := make(map[string]struct{}, len(snapshot.Profiles))
	for _, profile := range snapshot.Profiles {
		knownTypes[profile.NodeType] = struct{}{}
	}
	held := make(map[string]NodeView, len(snapshot.Nodes))
	for _, node := range snapshot.Nodes {
		held[node.ID] = node
	}

	seenBids := make(map[string]struct{}, len(plan.DesiredBids))
	requested := 0
	additionalRate := 0.0
	for _, bid := range plan.DesiredBids {
		if _, ok := knownTypes[bid.Selector.Type]; !ok {
			return fmt.Errorf("unknown resource type %q", bid.Selector.Type)
		}
		if bid.Count <= 0 {
			return fmt.Errorf("bid count for %q must be positive", bid.Selector.Type)
		}
		for key := range bid.Selector.Topology {
			if key != "locality" && key != "rel_to" {
				return fmt.Errorf("unsupported topology key %q", key)
			}
		}
		if math.IsNaN(bid.UnitPrice) || math.IsInf(bid.UnitPrice, 0) {
			return fmt.Errorf("invalid unit price for %q", bid.Selector.Type)
		}
		if bid.UnitPrice < cfg.MinBidPrice {
			return fmt.Errorf("unit_price %g for %q is below min_bid %g", bid.UnitPrice, bid.Selector.Type, cfg.MinBidPrice)
		}
		if cfg.MaxBidPrice > 0 && bid.UnitPrice > cfg.MaxBidPrice {
			return fmt.Errorf("unit_price %g for %q exceeds max_bid %g", bid.UnitPrice, bid.Selector.Type, cfg.MaxBidPrice)
		}
		currency := bid.Currency
		if currency == "" {
			return fmt.Errorf("currency is required for %q", bid.Selector.Type)
		}
		if !strings.EqualFold(currency, snapshot.Budget.Currency) {
			return fmt.Errorf("currency mismatch for %q", bid.Selector.Type)
		}
		key := selectorKey(bid.Selector)
		if _, exists := seenBids[key]; exists {
			return fmt.Errorf("duplicate desired bid for %q", bid.Selector.Type)
		}
		seenBids[key] = struct{}{}
		requested += bid.Count
		additionalRate += float64(bid.Count) * bid.UnitPrice
	}

	bidTypes := make(map[string]struct{}, len(plan.DesiredBids))
	for _, bid := range plan.DesiredBids {
		bidTypes[bid.Selector.Type] = struct{}{}
	}
	seenSells := make(map[string]struct{}, len(plan.SellNodeIDs))
	releasedRate := 0.0
	for _, id := range plan.SellNodeIDs {
		node, ok := held[id]
		if !ok {
			return fmt.Errorf("cannot sell unheld node %q", id)
		}
		if _, exists := seenSells[id]; exists {
			return fmt.Errorf("duplicate sell for node %q", id)
		}
		seenSells[id] = struct{}{}
		if node.Protected || node.Integrating || node.Draining || !node.CheckpointSafe {
			return fmt.Errorf("node %q is not safe to sell", id)
		}
		// A market sell of a node while bidding for the same type matches the
		// workload's own bid (a self-trade the exchange does not resolve).
		if _, buying := bidTypes[node.Type]; buying {
			return fmt.Errorf("plan sells %q while bidding for %s: selling and buying the same node type in one plan trades with yourself; either sell or buy that type", id, node.Type)
		}
		releasedRate += node.UnitSpendRate
	}

	resultingNodes := len(snapshot.Nodes) - len(plan.SellNodeIDs) + requested
	if resultingNodes > snapshot.MaxNodes {
		return fmt.Errorf("resulting node count %d outside [%d,%d]", resultingNodes, snapshot.MinNodes, snapshot.MaxNodes)
	}
	// min_nodes is a growth target (as in the simulators, which grow toward it
	// and protect nodes at or below it), not a floor on what a plan may buy:
	// under contention partial capacity must be acquirable. It only stops
	// plans from selling the workload below the target.
	if kept := len(snapshot.Nodes) - len(plan.SellNodeIDs); len(plan.SellNodeIDs) > 0 && kept < snapshot.MinNodes {
		return fmt.Errorf("selling %d nodes would leave %d held, below min_nodes %d", len(plan.SellNodeIDs), kept, snapshot.MinNodes)
	}
	horizonBudget := snapshot.Budget.Kind != BudgetRate
	if (!horizonBudget || cfg.BudgetHorizon == HorizonDeadline) && additionalRate > snapshot.Budget.MaxAdditionalCommitment+1e-9 {
		return fmt.Errorf("new bids %.3f exceed additional commitment %.3f: buy fewer nodes or a cheaper node type (bidding below market price does not get nodes)", additionalRate, snapshot.Budget.MaxAdditionalCommitment)
	}
	projectedRate := math.Max(0, snapshot.Budget.CurrentSpendRate-releasedRate) + additionalRate
	if snapshot.Budget.MaxSpendRate > 0 && projectedRate > snapshot.Budget.MaxSpendRate+1e-9 {
		return fmt.Errorf("projected spend rate %.3f exceeds %.3f: buy fewer nodes or a cheaper node type (bidding below market price does not get nodes)", projectedRate, snapshot.Budget.MaxSpendRate)
	}
	if horizonBudget && cfg.BudgetHorizon != HorizonOff && snapshot.Budget.RemainingHorizonTicks > 0 {
		horizon := float64(snapshot.Budget.RemainingHorizonTicks)
		if cfg.BudgetHorizon == HorizonCompletion {
			if ticks := ticksToComplete(snapshot, plan, seenSells); ticks > 0 && ticks < horizon {
				horizon = ticks
			}
		}
		projectedCost := projectedRate * horizon
		if projectedCost > snapshot.Budget.Remaining+1e-9 {
			return fmt.Errorf("projected cost %.3f over %.0f ticks exceeds remaining budget %.3f: buy fewer nodes or a cheaper node type (bidding below market price does not get nodes)", projectedCost, horizon, snapshot.Budget.Remaining)
		}
	}
	return nil
}

// ticksToComplete estimates how long the plan's resulting cluster needs to
// finish the remaining work (optimistically assuming bids fill). It returns 0
// when the workload reports no remaining-work metric or the plan has no
// throughput.
func ticksToComplete(snapshot Snapshot, plan MarketPlan, sold map[string]struct{}) float64 {
	remaining, ok := snapshot.Workload.Metrics[snapshot.Workload.Profile+".remaining_work"]
	if !ok {
		remaining, ok = snapshot.Workload.Metrics[snapshot.Workload.Profile+".remaining_epoch_work"]
	}
	if !ok || remaining <= 0 {
		return 0
	}
	tput := make(map[string]float64, len(snapshot.Profiles))
	for _, p := range snapshot.Profiles {
		tput[p.NodeType] = p.Metrics["throughput_per_tick"]
	}
	throughput := 0.0
	for _, n := range snapshot.Nodes {
		if _, isSold := sold[n.ID]; !isSold {
			throughput += tput[n.Type]
		}
	}
	for _, bid := range plan.DesiredBids {
		throughput += float64(bid.Count) * tput[bid.Selector.Type]
	}
	if throughput <= 0 {
		return 0
	}
	return math.Ceil(remaining / throughput)
}

func selectorKey(s ResourceSelector) string {
	key := s.Type + "\x00" + s.Topology["locality"] + "\x00" + s.Topology["rel_to"]
	return key
}

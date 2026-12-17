package ea

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
)

// RecordPolicyEvent appends autoscaler evidence using the EA's existing run ledger.
func (e *EA) RecordPolicyEvent(ctx context.Context, event string, payload any) {
	fields, ok := payload.(map[string]any)
	if !ok {
		fields = make(map[string]any)
		if raw, err := json.Marshal(payload); err == nil {
			_ = json.Unmarshal(raw, &fields)
		}
	}
	e.ledger(ctx, event, fields)
}

// MarketBook exposes a read-only quote lookup for snapshot construction.
func (e *EA) MarketBook(ctx context.Context, nodeType, locality, relTo string) (OrderBook, error) {
	var info *LocalityInfo
	if locality != "" {
		info = &LocalityInfo{Locality: locality, RelativeTo: relTo}
	}
	return e.fetchBook(ctx, nodeType, orderBookLookupInfo(nodeType, info))
}

// MarketStateSnapshot returns copies; callers cannot mutate EA state.
func (e *EA) MarketStateSnapshot() MarketState {
	e.holdMu.RLock()
	holdings := make([]HoldingSnapshot, 0, len(e.Holdings))
	for id, held := range e.Holdings {
		holdings = append(holdings, HoldingSnapshot{NodeID: id, Book: held.ob, ShrinkInProgress: held.shrkInProg, ProtectedUntil: held.protectUntil})
	}
	e.holdMu.RUnlock()
	e.orderMu.RLock()
	orders := make([]OrderSnapshot, 0, len(e.orderDetail))
	for id, info := range e.orderDetail {
		orders = append(orders, OrderSnapshot{ID: id, Info: info})
	}
	e.orderMu.RUnlock()
	sort.Slice(holdings, func(i, j int) bool { return holdings[i].NodeID < holdings[j].NodeID })
	sort.Slice(orders, func(i, j int) bool { return orders[i].ID < orders[j].ID })
	return MarketState{Holdings: holdings, Orders: orders}
}

// ApplyMarketPlan serializes and idempotently reconciles one validated plan.
// The caller owns policy validation; this boundary independently verifies that
// exact sell targets are still held and safe at execution time.
func (e *EA) ApplyMarketPlan(ctx context.Context, plan llmautoscaler.MarketPlan) error {
	e.planMu.Lock()
	defer e.planMu.Unlock()
	if sequence, exists := e.appliedPlans[plan.DecisionID]; exists {
		if sequence == plan.SnapshotSequence {
			return nil
		}
		return fmt.Errorf("decision ID %q was already used for snapshot %d", plan.DecisionID, sequence)
	}

	open, err := e.listOrders(ctx)
	if err != nil {
		return err
	}
	available := make(map[string][]string)
	cancelled := make(map[string]struct{})
	for id := range open {
		e.orderMu.RLock()
		info, known := e.orderDetail[id]
		e.orderMu.RUnlock()
		if !known || info.Side != "BUY" || info.Type != "LIMIT" {
			if err := e.cancelManagedOrder(ctx, id); err != nil {
				return err
			}
			cancelled[id] = struct{}{}
			continue
		}
		key := managedBidKey(info.Instrument, info.Locality, info.RelativeTo, info.Price)
		available[key] = append(available[key], id)
	}
	for key := range available {
		sort.Strings(available[key])
	}

	kept := make(map[string]struct{})
	for _, bid := range plan.DesiredBids {
		locality, relTo := bid.Selector.Topology["locality"], bid.Selector.Topology["rel_to"]
		key := managedBidKey(bid.Selector.Type, locality, relTo, bid.UnitPrice)
		ids := available[key]
		keepCount := bid.Count
		if keepCount > len(ids) {
			keepCount = len(ids)
		}
		for _, id := range ids[:keepCount] {
			kept[id] = struct{}{}
		}
		for i := keepCount; i < bid.Count; i++ {
			node := NodeSpec{NodeType: bid.Selector.Type, Locality: locality, RelTo: relTo, Meta: map[string]any{"decision_id": plan.DecisionID}}
			if err := e.submitBuy(ctx, node, bid.UnitPrice, plan.DecisionID); err != nil {
				return err
			}
		}
	}
	for id := range open {
		if _, ok := kept[id]; ok {
			continue
		}
		if _, ok := cancelled[id]; ok {
			continue
		}
		if err := e.cancelManagedOrder(ctx, id); err != nil {
			return err
		}
	}

	for _, nodeID := range plan.SellNodeIDs {
		e.holdMu.Lock()
		held, ok := e.Holdings[nodeID]
		if !ok {
			e.holdMu.Unlock()
			return fmt.Errorf("managed plan sell target %q is no longer held", nodeID)
		}
		if held.shrkInProg {
			e.holdMu.Unlock()
			continue
		}
		if time.Now().Before(held.protectUntil) {
			e.holdMu.Unlock()
			return fmt.Errorf("managed plan sell target %q is protected", nodeID)
		}
		held.shrkInProg = true
		e.Holdings[nodeID] = held
		e.holdMu.Unlock()
		if err := e.submitSell(ctx, NodeSpec{NodeType: nodeID}); err != nil {
			e.holdMu.Lock()
			held.shrkInProg = false
			e.Holdings[nodeID] = held
			e.holdMu.Unlock()
			return err
		}
		e.ledger(ctx, "managed_sell_submitted", map[string]any{"decision_id": plan.DecisionID, "instrument": nodeID})
	}
	e.appliedPlans[plan.DecisionID] = plan.SnapshotSequence
	e.ledger(ctx, "managed_plan_applied", map[string]any{"decision_id": plan.DecisionID, "snapshot_sequence": plan.SnapshotSequence})
	return nil
}

func (e *EA) cancelManagedOrder(ctx context.Context, id string) error {
	if err := e.cancelOrder(ctx, id); err != nil {
		return err
	}
	e.orderMu.Lock()
	delete(e.orderDetail, id)
	e.orderMu.Unlock()
	return nil
}

func managedBidKey(nodeType, locality, relTo string, price float64) string {
	return strings.Join([]string{nodeType, locality, relTo, fmt.Sprintf("%.9f", price)}, "\x00")
}

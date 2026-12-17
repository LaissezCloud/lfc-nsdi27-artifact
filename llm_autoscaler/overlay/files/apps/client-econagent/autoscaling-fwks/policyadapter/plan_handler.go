package policyadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
)

type PlanHandlerConfig struct {
	// Strict rejects plans whose snapshot sequence differs from the live one.
	// Otherwise the plan is re-stamped and validated against live state, which
	// still enforces every budget and safety rule.
	Strict     bool
	Validation llmautoscaler.ValidationConfig
	Record     llmautoscaler.Recorder
	// PlanPending reports whether the workload is blocked waiting for a plan
	// (e.g. a train checkpoint). Nil means never.
	PlanPending func() bool
}

// acceptsPlans reports whether market plans may still change the workload.
// Once it drains or finishes, its own FSM cancels orders and releases nodes;
// a late plan (decided on a stale window) would re-place bids after that
// cleanup and leave a finished job holding nodes forever.
func acceptsPlans(live llmautoscaler.Snapshot, planPending func() bool) bool {
	switch live.Workload.Phase {
	case "pending", "running", "checkpointing":
		return true
	}
	return planPending != nil && planPending()
}

// ManagedPlanHandler is the workload-side authority for externally proposed
// plans: nothing reaches the market without passing ValidatePlan against a
// freshly taken snapshot.
func ManagedPlanHandler(source llmautoscaler.SnapshotSource, executor llmautoscaler.PlanExecutor, cfg PlanHandlerConfig) http.Handler {
	if cfg.Record == nil {
		cfg.Record = func(context.Context, string, any) {}
	}
	var mu sync.Mutex
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		ctx := r.Context()
		var plan llmautoscaler.MarketPlan
		decoder := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&plan); err != nil {
			writePlanResponse(w, http.StatusBadRequest, llmautoscaler.PlanResponse{Status: llmautoscaler.PlanInvalid, Error: "decode plan: " + err.Error()})
			return
		}
		if plan.Diagnostics == nil {
			// MarketPlan tags diagnostics omitempty, so an empty map does not survive JSON.
			plan.Diagnostics = map[string]float64{}
		}
		live, err := source.Snapshot(ctx)
		if err != nil {
			writePlanResponse(w, http.StatusServiceUnavailable, llmautoscaler.PlanResponse{Status: llmautoscaler.PlanError, DecisionID: plan.DecisionID, Error: "snapshot: " + err.Error()})
			return
		}
		resp := llmautoscaler.PlanResponse{DecisionID: plan.DecisionID, LiveSequence: live.Sequence}
		if !acceptsPlans(live, cfg.PlanPending) {
			resp.Status, resp.Error = llmautoscaler.PlanRejected, "workload phase "+live.Workload.Phase+" no longer accepts market plans"
			cfg.Record(ctx, "llm_plan_rejected", map[string]any{"decision_id": plan.DecisionID, "error": resp.Error})
			writePlanResponse(w, http.StatusConflict, resp)
			return
		}
		if plan.SnapshotSequence != live.Sequence {
			if cfg.Strict {
				resp.Status, resp.Error = llmautoscaler.PlanRejected, "stale plan"
				cfg.Record(ctx, "llm_plan_rejected", map[string]any{"decision_id": plan.DecisionID, "error": resp.Error, "plan_sequence": plan.SnapshotSequence, "live_sequence": live.Sequence})
				writePlanResponse(w, http.StatusConflict, resp)
				return
			}
			cfg.Record(ctx, "llm_plan_restamped", map[string]any{"decision_id": plan.DecisionID, "plan_sequence": plan.SnapshotSequence, "live_sequence": live.Sequence})
			plan.SnapshotSequence = live.Sequence
		}
		if nudged := NudgeOffPriceGrid(&plan, cfg.Validation); len(nudged) > 0 {
			cfg.Record(ctx, "llm_plan_prices_nudged", map[string]any{"decision_id": plan.DecisionID, "nudged": nudged})
		}
		if err := llmautoscaler.ValidatePlan(live, plan, cfg.Validation); err != nil {
			resp.Status, resp.Error = llmautoscaler.PlanRejected, err.Error()
			cfg.Record(ctx, "llm_plan_rejected", map[string]any{"decision_id": plan.DecisionID, "error": resp.Error})
			writePlanResponse(w, http.StatusConflict, resp)
			return
		}
		if err := executor.ApplyMarketPlan(ctx, plan); err != nil {
			resp.Status, resp.Error = llmautoscaler.PlanError, err.Error()
			cfg.Record(ctx, "llm_plan_apply_failed", map[string]any{"decision_id": plan.DecisionID, "error": resp.Error})
			writePlanResponse(w, http.StatusBadGateway, resp)
			return
		}
		resp.Status = llmautoscaler.PlanApplied
		cfg.Record(ctx, "llm_plan_applied", map[string]any{"decision_id": plan.DecisionID, "snapshot_sequence": plan.SnapshotSequence, "rationale": plan.Rationale})
		writePlanResponse(w, http.StatusOK, resp)
	})
}

func writePlanResponse(w http.ResponseWriter, status int, resp llmautoscaler.PlanResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

// AgentHostForApp derives the sidecar agent's container name from the app
// container name: "<ns>_<base>_<i>" -> "<ns>_llmagent-<base>_<i>". The agent
// name deliberately does not start with "<ns>_<base>_" so evaluation tooling
// never mistakes it for an app replica.
func AgentHostForApp(appName, base string) (string, error) {
	idx := strings.LastIndex(appName, base+"_")
	if idx < 0 {
		return "", errors.New("app name " + appName + " does not contain " + base + "_")
	}
	return appName[:idx] + "llmagent-" + appName[idx:], nil
}

// PriceGrid is the granularity of the cloud's own prices, and PriceNudge the
// offset applied to bids that land exactly on it.
const (
	PriceGrid  = 0.01
	PriceNudge = 0.001
)

// NudgeOffPriceGrid moves bids that sit exactly on the cloud's price grid by
// one nudge. In the LFC exchange, when a workload sells a node it trades with
// the cloud's standing buy-back bid for that node, which the exchange then
// re-posts as an ask at the same price; if another workload's bid sits at
// exactly that price (behind the cloud's on time priority) the re-post crosses
// it, the exchange errors out before sending callbacks, and the node is lost
// to both sides. A bid off the grid can never tie with a cloud price: a higher
// one simply wins the sale on price priority. Bids already off the grid (e.g. a
// kept open bid at 0.501) are left alone, so repeating a bid never churns it.
func NudgeOffPriceGrid(plan *llmautoscaler.MarketPlan, v llmautoscaler.ValidationConfig) map[string]float64 {
	nudged := map[string]float64{}
	for i := range plan.DesiredBids {
		b := &plan.DesiredBids[i]
		steps := b.UnitPrice / PriceGrid
		if math.Abs(steps-math.Round(steps)) > 1e-6 {
			continue
		}
		price := b.UnitPrice + PriceNudge
		if v.MaxBidPrice > 0 && price > v.MaxBidPrice {
			price = b.UnitPrice - PriceNudge
			if price < v.MinBidPrice {
				continue // no room on either side; leave the tie possible rather than break a limit
			}
		}
		nudged[fmt.Sprintf("%s@%g", b.Selector.Type, b.UnitPrice)] = price
		b.UnitPrice = math.Round(price*1e6) / 1e6
	}
	return nudged
}

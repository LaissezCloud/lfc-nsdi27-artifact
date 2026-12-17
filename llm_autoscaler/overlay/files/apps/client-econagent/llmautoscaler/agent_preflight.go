package llmautoscaler

import (
	"context"
	"fmt"
	"time"
)

// PreflightScenarios returns synthetic windows covering the situations a live
// agent must handle for a profile. Each must produce an allowed, well-formed
// decision within the decision timeout.
func PreflightScenarios(profile string) map[string]TelemetryFrame {
	// Per-tick throughput per node type, as profiled by each simulator.
	tput := map[string][2]float64{"batch": {0.8, 1}, "infer": {100, 150}, "train": {0.8, 1}}[profile]
	base := func(phase string, metrics map[string]float64, budget BudgetEnvelope, minNodes, maxNodes int) TelemetryFrame {
		budget.Currency = "credits"
		return TelemetryFrame{App: "preflight_llm-" + profile + "-app_1", Profile: profile, Tick: 20, Metrics: metrics, MinBid: 0.01, BudgetHorizon: HorizonCompletion,
			Config: map[string]float64{"max_nodes": float64(maxNodes), "min_nodes": float64(minNodes)},
			Snapshot: Snapshot{Sequence: 3, ObservedAt: time.Now().UTC(), Workload: WorkloadView{Profile: profile, Phase: phase, Metrics: namespaced(profile, metrics)}, Budget: budget,
				Market:   []MarketView{{NodeType: "A100", Locality: "Anywhere", BestBid: 4, BestAsk: 6, Currency: "credits"}, {NodeType: "H100", Locality: "Anywhere", BestBid: 9, BestAsk: 12, Currency: "credits"}},
				Profiles: []PerformanceProfile{{NodeType: "A100", Metrics: map[string]float64{"throughput_per_tick": tput[0]}, ColdStartTicks: 2}, {NodeType: "H100", Metrics: map[string]float64{"throughput_per_tick": tput[1]}, ColdStartTicks: 2}},
				MinNodes: minNodes, MaxNodes: maxNodes}}
	}
	held := []NodeView{{ID: "H100_0001", Type: "H100", Ready: true, CheckpointSafe: true, UnitSpendRate: 12}}
	switch profile {
	case "batch":
		behind := base("running", map[string]float64{"remaining_work": 120, "total_work": 140, "deadline_ticks": 80, "current_throughput": 0, "committed_throughput": 0, "slo_penalty": 1},
			BudgetEnvelope{Kind: BudgetTotal, Remaining: 1500, RemainingHorizonTicks: 80, MaxAdditionalCommitment: 18.75}, 0, 4)
		ahead := base("running", map[string]float64{"remaining_work": 5, "total_work": 140, "deadline_ticks": 200, "current_throughput": 1, "committed_throughput": 1, "slo_penalty": 1},
			BudgetEnvelope{Kind: BudgetTotal, Remaining: 900, CurrentSpendRate: 12, RemainingHorizonTicks: 200, MaxAdditionalCommitment: 4.5}, 0, 4)
		ahead.Snapshot.Nodes = held
		return map[string]TelemetryFrame{"behind_schedule": behind, "on_track": ahead}
	case "infer":
		under := base("running", map[string]float64{"remaining_work": 400, "current_throughput": 150, "required_throughput": 500, "latency_target_ticks": 30, "within_target_fraction": 0.4},
			BudgetEnvelope{Kind: BudgetRate, Remaining: 1000, CurrentSpendRate: 12, MaxSpendRate: 1000, MaxAdditionalCommitment: 1000}, 1, 64)
		under.Snapshot.Nodes = held
		return map[string]TelemetryFrame{"under_provisioned": under}
	case "train":
		blocked := base("checkpointing", map[string]float64{"remaining_epoch_work": 6, "epoch_work": 6, "epoch_progress": 0, "epochs_remaining": 20, "current_throughput": 0, "target_throughput": 4},
			BudgetEnvelope{Kind: BudgetEpoch, Remaining: 200, MaxAdditionalCommitment: 200}, 0, 3)
		blocked.PlanAckPending = true
		running := base("running", map[string]float64{"remaining_epoch_work": 3, "epoch_work": 6, "epoch_progress": 3, "epochs_remaining": 12, "current_throughput": 1, "target_throughput": 4},
			BudgetEnvelope{Kind: BudgetEpoch, Remaining: 150, CurrentSpendRate: 12, RemainingHorizonTicks: 3, MaxAdditionalCommitment: 200}, 0, 3)
		running.Snapshot.Nodes = []NodeView{{ID: "H100_0001", Type: "H100", Ready: true, UnitSpendRate: 12}}
		return map[string]TelemetryFrame{"plan_required": blocked, "running": running}
	}
	return nil
}

// PreflightAttempts is how many consecutive windows a scenario may take to
// reach a valid decision. Live agents also see a rejection's reason on the
// next window, so one self-corrected mistake is acceptable; more is not.
const PreflightAttempts = 3

// RunAgentPreflight exercises the real model on every scenario for cfg.Profile
// without contacting any workload.
func RunAgentPreflight(ctx context.Context, cfg AgentConfig, model ToolCompleter) error {
	scenarios := PreflightScenarios(cfg.Profile)
	if len(scenarios) == 0 {
		return fmt.Errorf("no preflight scenarios for profile %q", cfg.Profile)
	}
	for _, name := range sortedKeys(scenarios) {
		frame := scenarios[name]
		store := NewTelemetryStore(8)
		agent := NewOTelAgent(cfg, store, model, nil)
		var failure error
		for attempt := 1; attempt <= PreflightAttempts; attempt++ {
			rec := agent.DecideOnce(ctx, store.Add(time.Now(), frame))
			fmt.Printf("{\"preflight\":%q,\"scenario\":%q,\"attempt\":%d,\"thinking\":%t,\"tool\":%q,\"outcome\":%q,\"latency_ms\":%d,\"prompt_tokens\":%d,\"output_tokens\":%d,\"detail\":%q,\"arguments\":%s}\n",
				cfg.Profile, name, attempt, rec.Thinking, rec.Tool, rec.Outcome, rec.LatencyMS, rec.PromptTokens, rec.OutputTokens, rec.Detail, orNull(rec.Arguments))
			switch {
			case rec.LatencyMS >= rec.TimeoutMS:
				return fmt.Errorf("%s: latency %dms exceeds decision timeout", name, rec.LatencyMS)
			case rec.Tool == "":
				failure = fmt.Errorf("%s: no decision: %s", name, rec.Detail)
			case rec.Outcome == PlanInvalid || rec.Outcome == PlanError:
				failure = fmt.Errorf("%s: %s: %s", name, rec.Outcome, rec.Detail)
			default:
				failure = nil
			}
			if failure == nil {
				break
			}
		}
		if failure != nil {
			return fmt.Errorf("%w (after %d attempts)", failure, PreflightAttempts)
		}
	}
	return nil
}

func namespaced(profile string, metrics map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(metrics))
	for k, v := range metrics {
		out[profile+"."+k] = v
	}
	return out
}

func orNull(raw []byte) string {
	if len(raw) == 0 {
		return "null"
	}
	return string(raw)
}

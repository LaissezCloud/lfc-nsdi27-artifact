package fsms

import "testing"

func TestExternalPolicyIsOptIn(t *testing.T) {
	batch := NewBatchSLOSimulator(1, false)
	infer := NewLLMInferSimulator(1, false)
	train := NewFTTrainSimulator(1)
	if batch.externalPolicy || infer.externalPolicy || train.externalPolicy {
		t.Fatal("legacy constructors unexpectedly enabled external policy")
	}
	EnableExternalPolicy(batch)
	EnableExternalPolicy(infer)
	EnableExternalPolicy(train)
	if !batch.externalPolicy || !infer.externalPolicy || !train.externalPolicy {
		t.Fatal("external policy was not enabled")
	}
}

func TestPolicyViewsCoverAllProfiles(t *testing.T) {
	tests := []struct {
		name string
		view PolicyView
		kind string
	}{
		{"batch", NewBatchSLOSimulator(1, false).PolicyView(), "total"},
		{"infer", NewLLMInferSimulator(1, false).PolicyView(), "rate"},
		{"train", NewFTTrainSimulator(1).PolicyView(), "epoch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.view.Profile != tt.name || tt.view.BudgetKind != tt.kind {
				t.Fatalf("unexpected view: %+v", tt.view)
			}
			if len(tt.view.Profiles) == 0 || tt.view.MaxNodes < tt.view.MinNodes {
				t.Fatalf("incomplete view: %+v", tt.view)
			}
		})
	}
}

func TestPolicyViewsExportConfiguredParameters(t *testing.T) {
	want := map[string][]string{
		"batch": {"initial_budget", "total_work", "initial_deadline_ticks", "slo_penalty_per_work", "miss_penalty_coeff", "max_nodes", "runtime_reconfig_scale", "pricing_reconfig_scale"},
		"infer": {"rate_budget", "latency_target_ticks", "min_nodes", "max_nodes", "runtime_reconfig_scale", "pricing_reconfig_scale"},
		"train": {"budget_per_epoch", "work_per_epoch", "target_throughput", "checkpoint_every_epochs", "topology_aware", "max_nodes", "runtime_reconfig_scale", "pricing_reconfig_scale"},
	}
	views := map[string]PolicyView{
		"batch": NewBatchSLOSimulator(1, false).PolicyView(),
		"infer": NewLLMInferSimulator(1, false).PolicyView(),
		"train": NewFTTrainSimulator(1).PolicyView(),
	}
	for profile, keys := range want {
		for _, key := range keys {
			if _, ok := views[profile].Config[key]; !ok {
				t.Errorf("%s policy view missing config %q", profile, key)
			}
		}
	}
	if views["train"].PlanAckPending {
		t.Error("idle legacy train simulator must not report a pending plan ack")
	}
}

func TestSimTickDefaultsAndParses(t *testing.T) {
	t.Setenv("LFC_SIM_TICK", "")
	if got := simTickFromEnv(); got != defaultSimTick {
		t.Fatalf("default tick = %s", got)
	}
	t.Setenv("LFC_SIM_TICK", "1s")
	if got := simTickFromEnv(); got.Seconds() != 1 {
		t.Fatalf("LFC_SIM_TICK=1s gave %s", got)
	}
	t.Setenv("LFC_SIM_TICK", "bogus")
	if got := simTickFromEnv(); got != defaultSimTick {
		t.Fatalf("invalid value must fall back, got %s", got)
	}
}

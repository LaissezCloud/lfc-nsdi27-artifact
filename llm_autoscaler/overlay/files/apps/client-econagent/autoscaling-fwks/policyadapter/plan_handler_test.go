package policyadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type fixedSource struct{ snapshot llmautoscaler.Snapshot }

func (s fixedSource) Snapshot(context.Context) (llmautoscaler.Snapshot, error) {
	return s.snapshot, nil
}

type recordingExecutor struct{ plans []llmautoscaler.MarketPlan }

func (e *recordingExecutor) ApplyMarketPlan(_ context.Context, p llmautoscaler.MarketPlan) error {
	e.plans = append(e.plans, p)
	return nil
}

func fixture() (llmautoscaler.Snapshot, llmautoscaler.MarketPlan) {
	s := llmautoscaler.Snapshot{Sequence: 7, Workload: llmautoscaler.WorkloadView{Profile: "batch", Phase: "running"},
		Budget:   llmautoscaler.BudgetEnvelope{Kind: llmautoscaler.BudgetTotal, Remaining: 100, CurrentSpendRate: 2, MaxSpendRate: 10, RemainingHorizonTicks: 10, MaxAdditionalCommitment: 8, Currency: "credits"},
		Nodes:    []llmautoscaler.NodeView{{ID: "A100_1", Type: "A100", Ready: true, CheckpointSafe: true, UnitSpendRate: 2}},
		Profiles: []llmautoscaler.PerformanceProfile{{NodeType: "A100"}, {NodeType: "H100"}}, MaxNodes: 4}
	p := llmautoscaler.MarketPlan{DecisionID: "d-1", SnapshotSequence: 7,
		DesiredBids: []llmautoscaler.DesiredBid{{Selector: llmautoscaler.ResourceSelector{Type: "H100", Topology: map[string]string{"locality": "Anywhere"}}, Count: 1, UnitPrice: 3, Currency: "credits"}},
		SellNodeIDs: []string{}, Rationale: "grow", Diagnostics: map[string]float64{}}
	return s, p
}

func post(t *testing.T, h http.Handler, plan llmautoscaler.MarketPlan) (int, llmautoscaler.PlanResponse) {
	t.Helper()
	body, _ := json.Marshal(plan)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/managed-plan", bytes.NewReader(body)))
	var resp llmautoscaler.PlanResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return rec.Code, resp
}

func TestManagedPlanHandler(t *testing.T) {
	snapshot, plan := fixture()
	t.Run("applies valid plan", func(t *testing.T) {
		exec := &recordingExecutor{}
		code, resp := post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, PlanHandlerConfig{}), plan)
		if code != http.StatusOK || resp.Status != llmautoscaler.PlanApplied || len(exec.plans) != 1 {
			t.Fatalf("code=%d resp=%+v applied=%d", code, resp, len(exec.plans))
		}
	})
	t.Run("restamps stale plan by default", func(t *testing.T) {
		exec := &recordingExecutor{}
		stale := plan
		stale.SnapshotSequence = 3
		code, resp := post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, PlanHandlerConfig{}), stale)
		if code != http.StatusOK || len(exec.plans) != 1 || exec.plans[0].SnapshotSequence != 7 || resp.LiveSequence != 7 {
			t.Fatalf("code=%d resp=%+v plans=%+v", code, resp, exec.plans)
		}
	})
	t.Run("strict rejects stale plan", func(t *testing.T) {
		exec := &recordingExecutor{}
		stale := plan
		stale.SnapshotSequence = 3
		code, resp := post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, PlanHandlerConfig{Strict: true}), stale)
		if code != http.StatusConflict || resp.Status != llmautoscaler.PlanRejected || len(exec.plans) != 0 {
			t.Fatalf("code=%d resp=%+v", code, resp)
		}
	})
	t.Run("rejects over budget and bid cap", func(t *testing.T) {
		for _, cfg := range []PlanHandlerConfig{{}, {Validation: llmautoscaler.ValidationConfig{MaxBidPrice: 1}}} {
			exec := &recordingExecutor{}
			p := plan
			if cfg.Validation.MaxBidPrice == 0 {
				p.DesiredBids = []llmautoscaler.DesiredBid{{Selector: p.DesiredBids[0].Selector, Count: 1, UnitPrice: 50, Currency: "credits"}}
			}
			code, resp := post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, cfg), p)
			if code != http.StatusConflict || resp.Status != llmautoscaler.PlanRejected || len(exec.plans) != 0 {
				t.Fatalf("cfg=%+v code=%d resp=%+v", cfg, code, resp)
			}
		}
	})
}

func TestAgentHostForApp(t *testing.T) {
	for in, want := range map[string]string{"62c76af0_llm-batch-app_2": "62c76af0_llmagent-llm-batch-app_2", "llm-train-app_1": "llmagent-llm-train-app_1"} {
		base := "llm-batch-app"
		if in == "llm-train-app_1" {
			base = "llm-train-app"
		}
		got, err := AgentHostForApp(in, base)
		if err != nil || got != want {
			t.Fatalf("AgentHostForApp(%q)=%q,%v want %q", in, got, err, want)
		}
	}
	if _, err := AgentHostForApp("62c76af0_batch-app_1", "llm-batch-app"); err == nil {
		t.Fatal("mismatched base accepted")
	}
}

func TestStartTelemetryExportsEncodedFrame(t *testing.T) {
	snapshot, _ := fixture()
	frame := llmautoscaler.TelemetryFrame{App: "a", Profile: "batch", Snapshot: snapshot, Config: map[string]float64{"initial_budget": 1500}, Metrics: map[string]float64{"remaining_work": 10}}
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := StartTelemetry(ctx, provider.Meter("t"), func(context.Context) (llmautoscaler.TelemetryFrame, error) { return frame, nil }, time.Hour); err != nil {
		t.Fatal(err)
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	got := 0
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if g, ok := m.Data.(metricdata.Gauge[float64]); ok {
				got += len(g.DataPoints)
			}
		}
	}
	if want := len(llmautoscaler.EncodeTelemetryFrame(frame)); got != want {
		t.Fatalf("exported %d points, want %d", got, want)
	}
}

func TestManagedPlanHandlerRejectsAfterWorkloadStopsDeciding(t *testing.T) {
	snapshot, plan := fixture()
	snapshot.Workload.Phase = "draining"
	exec := &recordingExecutor{}
	code, resp := post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, PlanHandlerConfig{}), plan)
	if code != http.StatusConflict || resp.Status != llmautoscaler.PlanRejected || len(exec.plans) != 0 {
		t.Fatalf("late plan applied: code=%d resp=%+v", code, resp)
	}
	pending := func() bool { return true }
	code, _ = post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, PlanHandlerConfig{PlanPending: pending}), plan)
	if code != http.StatusOK || len(exec.plans) != 1 {
		t.Fatalf("plan required by the workload was not applied: code=%d", code)
	}
}

func TestNudgeOffPriceGrid(t *testing.T) {
	plan := llmautoscaler.MarketPlan{DesiredBids: []llmautoscaler.DesiredBid{
		{Selector: llmautoscaler.ResourceSelector{Type: "H100"}, Count: 2, UnitPrice: 0.5},
		{Selector: llmautoscaler.ResourceSelector{Type: "A100"}, Count: 1, UnitPrice: 0.501},
		{Selector: llmautoscaler.ResourceSelector{Type: "L4"}, Count: 1, UnitPrice: 2},
	}}
	nudged := NudgeOffPriceGrid(&plan, llmautoscaler.ValidationConfig{MinBidPrice: 0.01, MaxBidPrice: 2})
	if plan.DesiredBids[0].UnitPrice != 0.501 || plan.DesiredBids[1].UnitPrice != 0.501 || plan.DesiredBids[2].UnitPrice != 1.999 {
		t.Fatalf("prices after nudge: %+v", plan.DesiredBids)
	}
	if len(nudged) != 2 {
		t.Fatalf("expected exactly the two on-grid bids to be nudged: %v", nudged)
	}
	again := NudgeOffPriceGrid(&plan, llmautoscaler.ValidationConfig{MinBidPrice: 0.01, MaxBidPrice: 2})
	if len(again) != 0 {
		t.Fatalf("repeating nudged bids must not churn them: %v", again)
	}
}

func TestManagedPlanHandlerNudgesBeforeApplying(t *testing.T) {
	snapshot, plan := fixture() // bid H100 at 3 (on grid)
	exec := &recordingExecutor{}
	code, _ := post(t, ManagedPlanHandler(fixedSource{snapshot}, exec, PlanHandlerConfig{}), plan)
	if code != http.StatusOK || exec.plans[0].DesiredBids[0].UnitPrice != 3.001 {
		t.Fatalf("code=%d applied=%+v", code, exec.plans)
	}
}

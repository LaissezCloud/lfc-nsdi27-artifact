package llmautoscaler

import (
	"reflect"
	"testing"
	"time"
)

func frameFixture() TelemetryFrame {
	s, _ := validFixture()
	s.Nodes[0].Topology = map[string]string{"scale_out": "0", "scale_up": "1"}
	s.Nodes[0].Ready = true
	s.Market = []MarketView{{NodeType: "H100", Locality: "Anywhere", BestBid: 3, BestAsk: 4, Currency: "credits"}}
	s.Profiles = []PerformanceProfile{{NodeType: "A100", Metrics: map[string]float64{"throughput_per_tick": 0.8}, ColdStartTicks: 2}, {NodeType: "H100", Metrics: map[string]float64{"throughput_per_tick": 1}, ColdStartTicks: 2}}
	s.Workload.Metrics = map[string]float64{"batch.remaining_work": 40}
	s.Pending = []PendingAction{{ID: "o1", Action: "buy", NodeType: "H100", Count: 1}}
	return TelemetryFrame{App: "ns_llm-batch-app_1", Profile: "batch", Snapshot: s, Tick: 12,
		Config: map[string]float64{"initial_budget": 1500}, Metrics: map[string]float64{"remaining_work": 40},
		OpenBids: []OpenBid{{OrderID: "o1", NodeType: "H100", Locality: "Anywhere", Price: 3.5}}, MinBid: 0.01, MaxBid: 50, BudgetHorizon: HorizonCompletion}
}

func TestTelemetryFrameRoundTrip(t *testing.T) {
	want := frameFixture()
	got, err := DecodeTelemetryFrame(want.App, want.Profile, want.Snapshot.ObservedAt, EncodeTelemetryFrame(want))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("round trip mismatch\n got: %+v\nwant: %+v", got, want)
	}
	if err := ValidatePlan(got.Snapshot, func() MarketPlan { _, p := validFixture(); return p }(), ValidationConfig{}); err != nil {
		t.Fatalf("decoded snapshot no longer validates the fixture plan: %v", err)
	}
}

func TestDecodeTelemetryFrameRequiresCoreSeries(t *testing.T) {
	if _, err := DecodeTelemetryFrame("a", "batch", time.Now(), []TelemetryPoint{{Name: MetricTick, Value: 1}}); err == nil {
		t.Fatal("frame without sequence and phase was accepted")
	}
}

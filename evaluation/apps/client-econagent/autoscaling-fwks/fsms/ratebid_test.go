package fsms

import (
	"math"
	"os"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

func near(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-3 {
		t.Fatalf("%s = %.4f, want %.4f", name, got, want)
	}
}

func unsetAll(keys ...string) {
	for _, k := range keys {
		os.Unsetenv(k)
	}
}

// Analytic checks of the budget-driven rate bids at the documented defaults
// (fsms/ratebid.go): batch W=400, D=720, B=624, C=80.
func TestBatchRateBidAtDefaults(t *testing.T) {
	unsetAll("BATCH_APP_BUDGET", "BATCH_APP_DEADLINE", "BATCH_APP_WORK_TOTAL", "BATCH_APP_SLO_PENALTY",
		"BATCH_SLO_MISS_PENALTY_COEFF", "BATCH_APP_MAX_NODES")
	s := NewBatchSLOSimulator(1, true)
	s.work2do = s.work2dof // Running-state bookkeeping
	c := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	h100 := EA.NodeSpec{NodeType: "H100"}
	near(t, "value_per_work", s.Value_per_work(), 892.0/400.0)
	// Empty cluster: the node closes the whole 400 gap over a C+400 tick hold.
	near(t, "useful GROW empty", s.Useful_rate(h100, "GROW"), 400.0/(c+400.0))
	near(t, "static limit", s.Static_limit(h100), 892.0/400.0*400.0/(c+400.0))
	// ... which clears the on-demand list (1.43): FCFS rejects bids below it.
	if s.Static_limit(h100) < 1.43 {
		t.Fatalf("first-node bid %.3f is below the on-demand list 1.43", s.Static_limit(h100))
	}
	// An A100 (0.6) can close only 0.6 x (D - C) = 384 of the 400 by the deadline,
	// over a hold that runs to the deadline: worth proportionally less per tick.
	closedA := math.Min(400.0, 0.6*(720.0-c))
	near(t, "useful GROW A100", s.Useful_rate(EA.NodeSpec{NodeType: "A100"}, "GROW"), closedA/(c+closedA/0.6))
	// Holding one H100 on track: a second closes no gap; the held one would open
	// a 400 gap over its 400-tick hold, plus the stall of getting it back.
	s.cluster.nodes["H100_0001"] = NodeInfo{}
	near(t, "useful GROW surplus", s.Useful_rate(h100, "GROW"), 0.0)
	near(t, "useful SHRINK needed", s.Useful_rate(EA.NodeSpec{NodeType: "H100_0001"}, "SHRINK"), (400.0+c)/400.0)
	// Too late for a cold start to pay off: 150 ticks left, 350 work, one node.
	s.deadline, s.work2do = 150, 350
	near(t, "useful GROW too late", s.Useful_rate(h100, "GROW"), 0.0)
}

func TestInferRateBidAtDefaults(t *testing.T) {
	unsetAll("INFER_APP_BUDGET", "INFER_APP_MAX_TICKS", "INFER_APP_SLO_PENALTY", "INFER_APP_MISS_PENALTY_COEFF",
		"INFER_APP_MIN_NODES", "INFER_APP_LATENCY_TICKS")
	s := NewLLMInferSimulator(1, false)
	// Steady state of the Azure code trace at 21 req/s, 6 s ticks, 1e4-token
	// units: 32.5 units arrive per tick and the backlog is exactly one tick's
	// arrivals, so the required throughput is the arrival rate.
	s.arrivalRate, s.work2do = 32.5, 32.5
	c := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	tput := s.Get_machtype_work_per_time("H100")
	near(t, "required", s.Required_work_per_time(), 32.5)
	near(t, "value_per_work", s.Value_per_work(), (4183.0/750.0)/32.5)
	// First replica: all of its throughput is needed; the stall wastes only its own
	// cold start (nothing else is held), amortised over the horizon.
	near(t, "useful GROW first", s.Useful_rate(EA.NodeSpec{NodeType: "H100"}, "GROW"), tput-c*tput/750.0)
	// A backlog is drained over the SLO window, not demanded in one tick: after a
	// 10-tick stall (backlog 10 x 32.5) the requirement grows by 1/3, not 10x.
	s.work2do = 32.5 + 10*32.5
	near(t, "required after stall", s.Required_work_per_time(), 32.5+10*32.5/s.latencyTarget)
	// ... and the value of work is anchored to the arrival stream, so being
	// behind makes a replica worth more (more of its throughput is needed),
	// never less: the first replica's bid rises with the backlog.
	near(t, "value stable under backlog", s.Value_per_work(), (4183.0/750.0)/32.5)
	if s.Useful_rate(EA.NodeSpec{NodeType: "H100"}, "GROW") < tput-c*tput/750.0-1e-9 {
		t.Fatalf("useful rate fell under backlog")
	}
	// Capacity beyond the requirement is worth nothing.
	s.arrivalRate, s.work2do = 5.0, 5.0
	s.cluster.nodes["H100_0001"] = NodeInfo{}
	near(t, "useful GROW surplus", s.Useful_rate(EA.NodeSpec{NodeType: "H100"}, "GROW"), 0.0)
}

func TestTrainRateBidAtDefaults(t *testing.T) {
	unsetAll("TRAIN_APP_BUDGET", "TRAIN_APP_WORK_PER_EPOCH", "TRAIN_APP_SLO_WINDOW_TICKS", "TRAIN_APP_SLO_PENALTY",
		"TRAIN_APP_MISS_PENALTY_COEFF", "TRAIN_APP_MAX_TICKS", "TRAIN_APP_MAX_NODES")
	s := NewFTTrainSimulator(1)
	s.work2do, s.budget = s.workPepo, s.budgPepo
	c := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	near(t, "value_per_work", s.Value_per_work(), 76.7/40.0)
	// Empty cluster, fresh window, 20 x 40 work left in a 750-tick run: the node
	// serves every remaining epoch, so its cold start is amortised over the run,
	// min(800, 750 - C) work over a C + that/1.0 tick hold.
	closed := math.Min(800.0, 750.0-c)
	near(t, "useful GROW first", s.Useful_rate(EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}, "GROW"), closed/(c+closed))
	if bid := s.Value_per_work() * s.Useful_rate(EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}, "GROW"); bid < 1.43 {
		t.Fatalf("first-node bid %.3f is below the on-demand list 1.43", bid)
	}
}

// Near the end of the horizon a left-over budget must not make the value of
// work or a replica's usefulness diverge.
func TestInferNoEndOfHorizonExplosion(t *testing.T) {
	unsetAll("INFER_APP_BUDGET", "INFER_APP_MAX_TICKS", "INFER_APP_SLO_PENALTY", "INFER_APP_MISS_PENALTY_COEFF",
		"INFER_APP_MIN_NODES", "INFER_APP_LATENCY_TICKS")
	s := NewLLMInferSimulator(1, false)
	s.arrivalRate, s.work2do = 32.5, 32.5
	v0 := s.Value_per_work()
	s.Tick, s.budget = s.maxTicks-1, 1800 // 43% of the budget left, 1 tick to go
	if v := s.Value_per_work(); v > v0+1e-9 {
		t.Fatalf("value of work rose to %.3f (opening %.3f) with budget left at the end", v, v0)
	}
	s.Tick, s.budget = s.maxTicks/2, 10 // budget nearly spent mid-run: value falls below plan
	if v := s.Value_per_work(); v >= v0 {
		t.Fatalf("value did not follow a depleted budget: %.3f", v)
	}
	s.Tick, s.budget = s.maxTicks-1, 1800
	s.cluster.nodes["H100_0001"] = NodeInfo{}
	s.cluster.nodes["H100_0002"] = NodeInfo{}
	tput := s.Get_machtype_work_per_time("H100")
	s.arrivalRate, s.work2do = 2*tput, 2*tput
	if u := s.Useful_rate(EA.NodeSpec{NodeType: "H100_0001"}, "SHRINK"); u > 3*tput+1e-9 {
		t.Fatalf("SHRINK usefulness %.1f exceeds the replica plus the whole stalled cluster (%.1f)", u, 3*tput)
	}
}

// Train's budget is per epoch, so the hold it must pay for at a posted price is
// the rest of the current epoch, not the rest of the run.
func TestTrainHoldTicksIsPerEpoch(t *testing.T) {
	unsetAll("TRAIN_APP_BUDGET", "TRAIN_APP_WORK_PER_EPOCH", "TRAIN_APP_SLO_WINDOW_TICKS", "TRAIN_APP_MAX_TICKS")
	s := NewFTTrainSimulator(1)
	s.work2do = s.workPepo
	rate := s.Get_machtype_work_per_time("H100")
	want := int(math.Ceil(s.workPepo / rate))
	if got := s.Hold_ticks(EA.NodeSpec{NodeType: "H100"}); got != want {
		t.Fatalf("Hold_ticks = %d, want %d (one epoch of %.0f work at %.3f/tick)", got, want, s.workPepo, rate)
	}
}

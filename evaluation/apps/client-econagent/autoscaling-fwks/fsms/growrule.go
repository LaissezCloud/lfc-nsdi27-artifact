package fsms

import (
	"math"
	"os"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// growFastest (LFC_APP_GROW=fastest): batch and training jobs request any node
// with which they finish sooner within their budget, also when they would meet
// the deadline without it. Under a posted price, which does not show demand by
// others, batch requests its whole size at once and keeps it until it is done;
// where the market shows prices it adds one free node at a time and keeps a
// surplus node only while the rent stays at what it accepted. Held nodes are
// priced with the restart that losing them costs, and a job pauses only with
// enough time left to wait. Unset: jobs take what the deadline needs.
func growFastest() bool {
	return os.Getenv("LFC_APP_GROW") == "fastest"
}

// chooseGrowth is choosePlan and, with growFastest, when the tenant needs no
// other node, the free node with which it finishes soonest within its budget.
func chooseGrowth(opts []planOption, work, ticksLeft, budget float64, avoid map[string]int) int {
	i := choosePlan(opts, work, ticksLeft, budget, avoid)
	if i < 0 || !opts[i].stay || !growFastest() {
		return i
	}
	best, soonest := i, opts[i].finishTicks(work)
	for k, o := range opts {
		if _, bad := avoid[specKey(o.spec)]; o.stay || bad || !(o.posted || (o.free && o.available)) {
			continue
		}
		if f := o.finishTicks(work); f < soonest-1 && o.spendRate*f <= budget {
			best, soonest = k, f
		}
	}
	return best
}

// extraNodes is how many more nodes of the type of c the job requests at once
// under a posted price: the size with which it finishes soonest within its budget.
func (s *BatchSLOSimulator) extraNodes(c planOption) int {
	if !growFastest() || !c.posted {
		return 0
	}
	r := s.Get_machtype_work_per_time(c.spec.NodeType)
	total, held := r, 1
	for k := range s.cluster.nodes {
		total, held = total+s.Get_machtype_work_per_time(machTypeOf(k)), held+1
	}
	best, soonest := 0, c.finishTicks(s.work2do)
	for m := 1; held+m <= s.maxNodes; m++ {
		o := c
		o.rate = batchThroughput(total+float64(m)*r, held+m)
		o.spendRate += float64(m) * c.price
		if f := o.finishTicks(s.work2do); f < soonest-1 && o.spendRate*f <= s.budget {
			best, soonest = m, f
		}
	}
	return best
}

// granted counts down the nodes still requested (one was granted or refused).
func (s *BatchSLOSimulator) granted() {
	s.pendingN = max(s.pendingN-1, 0)
	s.grow_blk = s.pendingN > 0
}

// batchScaleout is the throughput factor of a batch job on several nodes
// (BATCH_APP_SCALEOUT_FACTOR, as TRAIN_APP_SCALEOUT_FACTOR); unset: none.
var batchScaleout = bidEnvFloat("BATCH_APP_SCALEOUT_FACTOR", 0)

// batchThroughput is the work per tick of n nodes with the given total rate.
func batchThroughput(total float64, n int) float64 {
	if n <= 1 || batchScaleout <= 0 {
		return total
	}
	return total * batchScaleout * dataParallelEfficiency(n)
}

// rateWith is the throughput after adding a node of type add and giving up the
// held node drop (either may be empty).
func (s *BatchSLOSimulator) rateWith(add, drop string) float64 {
	total, n := 0.0, 0
	for k := range s.cluster.nodes {
		total, n = total+s.Get_machtype_work_per_time(machTypeOf(k)), n+1
	}
	if drop != "" && n > 0 {
		total, n = total-s.Get_machtype_work_per_time(machTypeOf(drop)), n-1
	}
	if add != "" {
		total, n = total+s.Get_machtype_work_per_time(machTypeOf(add)), n+1
	}
	return math.Max(0, batchThroughput(total, n))
}

// Surplus reports whether held node n only makes the job finish sooner: its
// loss opens no shortfall.
func (s *BatchSLOSimulator) Surplus(n EA.NodeSpec, gs string) bool {
	return growFastest() && s.Useful_rate(n, gs) <= 0 && s.rateWith("", "") > 0 &&
		((gs == "SHRINK" && s.rateWith("", n.NodeType) < s.rateWith("", "")) ||
			(gs != "SHRINK" && s.rateWith(n.NodeType, "") > s.rateWith("", "")))
}

// Surplus is BatchSLOSimulator.Surplus for training.
func (s *FTTrainSimulator) Surplus(n EA.NodeSpec, gs string) bool {
	committed, projected := s.Profiled_marginal_util_tput(n, gs)
	return growFastest() && committed > 0 && s.Useful_rate(n, gs) <= 0 && (projected > committed) == (gs != "SHRINK") && projected != committed
}

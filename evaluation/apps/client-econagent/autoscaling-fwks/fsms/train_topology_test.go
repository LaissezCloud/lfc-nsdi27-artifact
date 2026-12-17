package fsms

import (
	"context"
	"math"
	"net/http"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func trainClusterWithInfo(nodes map[string]NodeInfo) Cluster {
	return Cluster{nodes: cloneNodeMap(nodes)}
}

// Placed best counts 1.0; ScaleOut is the published VGG19 penalty (Tiresias
// Fig. 3, 0.71); ScaleUp and Anywhere keep the original ratios (no source).
func TestTrainTopologyMultiplierHierarchy(t *testing.T) {
	for _, tc := range []struct {
		loc  string
		want float64
	}{
		{trainLocalitySameNUMA, 1.0}, {trainLocalitySameSocket, 1.0}, {trainLocalityScaleUp, 1.5 / 1.6},
		{trainLocalityScaleOut, 0.71}, {trainLocalityAnywhere, 0.71 / 1.2},
	} {
		near(t, tc.loc, trainLocalityMultiplier(tc.loc), tc.want)
	}
}

// On micro_v2 every same-type pair shares a socket, so it delivers exactly the
// original (topology-off) throughput 2 x rate x eta(2); a lone node its rate.
func TestTrainMicroV2SameTypePairsGiveOriginalThroughput(t *testing.T) {
	setPhysicalTopologyForTest(map[string]NodeInfo{ // cluster.micro_v2.json
		"H100_0001": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 1},
		"H100_0002": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 2},
		"A100_0001": {ScaleOutID: 1, ScaleUpID: 0, SocketID: 0, NumaID: 1},
		"A100_0002": {ScaleOutID: 1, ScaleUpID: 0, SocketID: 0, NumaID: 2},
	})
	defer setPhysicalTopologyForTest(nil)
	s := NewFTTrainSimulator(1)
	eta := dataParallelEfficiency(2)
	near(t, "H100 pair", s.physicalThroughput(map[string]struct{}{"H100_0001": {}, "H100_0002": {}}), 2*1.0*eta)
	near(t, "A100 pair", s.physicalThroughput(map[string]struct{}{"A100_0001": {}, "A100_0002": {}}), 2*0.45*eta)
	near(t, "lone H100", s.physicalThroughput(map[string]struct{}{"H100_0001": {}}), 1.0)
}

// What the tenant BELIEVES a configuration delivers depends on the toggle:
// aware, it applies the locality law to the scopes it requested; oblivious, it
// counts every node at its type's rate.
func TestTrainPlannerBeliefDependsOnToggle(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
		"H100_0002": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	eta := dataParallelEfficiency(2)
	s.topologyAware = true
	near(t, "aware belief, SameNUMA pair", s.Committed_work_per_time(), 2.0*eta)
	s.topologyAware = false
	near(t, "oblivious belief", s.Committed_work_per_time(), 2.0*eta)
	s.cluster.nodes["H100_0002"] = NodeInfo{ScaleOutID: 2}
	s.topologyAware = true
	near(t, "aware belief, Anywhere pair", s.Committed_work_per_time(), 2.0*0.71/1.2*eta)
	s.topologyAware = false
	near(t, "oblivious belief, Anywhere pair", s.Committed_work_per_time(), 2.0*eta)
}

// What a placement physically delivers does not depend on the toggle.
func TestTrainPhysicalThroughputSameInBothSettings(t *testing.T) {
	setPhysicalTopologyForTest(map[string]NodeInfo{ // cluster.micro_v2.json
		"H100_0001": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 1},
		"H100_0002": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 2},
		"A100_0001": {ScaleOutID: 1, ScaleUpID: 0, SocketID: 0, NumaID: 1},
	})
	defer setPhysicalTopologyForTest(nil)
	eta := dataParallelEfficiency(2)
	for _, tc := range []struct {
		nodes []string
		want  float64
	}{
		{[]string{"H100_0001", "H100_0002"}, (1.0 + 1.0) * eta},               // same socket, other NUMA
		{[]string{"H100_0001", "A100_0001"}, (1.0 + 0.45) * 0.71 / 1.2 * eta}, // other scale-out group, although both numa 1
		{[]string{"H100_0001"}, 1.0},
	} {
		got := map[bool]float64{}
		for _, aware := range []bool{false, true} {
			s := NewFTTrainSimulator(1)
			s.topologyAware = aware
			nodes := map[string]NodeInfo{}
			for _, n := range tc.nodes {
				// what the tenant knows: requested Anywhere (oblivious) -> distinct ids
				nodes[n] = synthesizeNodeInfo(nodes, trainLocalityAnywhere, "")
				s.deployedNodes[n] = struct{}{}
			}
			s.cluster = trainClusterWithInfo(nodes)
			got[aware] = s.Current_work_per_time()
		}
		near(t, "physical off", got[false], tc.want)
		near(t, "physical on", got[true], tc.want)
	}
}

func TestTrainNodeRelationIsHierarchical(t *testing.T) {
	a := NodeInfo{ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 1}
	for _, tc := range []struct {
		b    NodeInfo
		want string
	}{
		{NodeInfo{ScaleOutID: 1, ScaleUpID: 0, SocketID: 0, NumaID: 1}, trainLocalityAnywhere},
		{NodeInfo{ScaleOutID: 0, ScaleUpID: 1, SocketID: 0, NumaID: 1}, trainLocalityScaleOut},
		{NodeInfo{ScaleOutID: 0, ScaleUpID: 0, SocketID: 1, NumaID: 1}, trainLocalityScaleUp},
		{NodeInfo{ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 2}, trainLocalitySameSocket},
		{a, trainLocalitySameNUMA},
	} {
		if got := trainNodeRelation(a, tc.b); got != tc.want {
			t.Fatalf("relation(%+v) = %s, want %s", tc.b, got, tc.want)
		}
	}
}

func TestParsePhysicalTopology(t *testing.T) {
	topo, err := parsePhysicalTopology([]byte(`[{"name":"H100_0001","type":"H100","scale_out":0,"scale_up":1,"socket":0,"numa":2,"price":1.43}]`))
	if err != nil || topo["H100_0001"] != (NodeInfo{ScaleOutID: 0, ScaleUpID: 1, SocketID: 0, NumaID: 2}) {
		t.Fatalf("parse: %v %+v", err, topo)
	}
}

func TestTrainDesiredNodesStayPricingProtected(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
		"A100_0001": {ScaleOutID: 2, ScaleUpID: 2, SocketID: 2, NumaID: 2},
	})
	s.setDesiredTypeCounts([]string{"H100", "A100"})
	s.Tick = 300 // 800 work at 1.52/tick needs 526 of 450 ticks left: behind

	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatal("expected desired H100 node to remain pricing-protected")
	}
	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "A100_0001"}) {
		t.Fatal("expected desired A100 node to remain pricing-protected")
	}

	// far enough ahead (526 + 2 x 25 <= 750 at tick 0): not held at any price
	s.Tick = 0
	if !s.CanPause() || s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatal("ahead: a planned node is no longer protected (rule 3)")
	}
	// a node still integrating stays protected
	s.pendingIntegration = map[string]struct{}{"A100_0001": {}}
	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "A100_0001"}) {
		t.Fatal("integrating node must stay protected")
	}
}

func TestTrainMarginalUtilityChangesWithLocality(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.topologyAware = true
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})

	baseAnywhere, growAnywhere := s.Profiled_marginal_util_tput(EA.NodeSpec{
		NodeType: "H100",
		Locality: trainLocalityAnywhere,
	}, "GROW")
	baseNUMA, growNUMA := s.Profiled_marginal_util_tput(EA.NodeSpec{
		NodeType: "H100",
		Locality: trainLocalitySameNUMA,
		RelTo:    "H100_0001",
	}, "GROW")

	if baseAnywhere != 1.0 || baseNUMA != 1.0 {
		t.Fatalf("base throughput mismatch: anywhere=%.3f sameNUMA=%.3f", baseAnywhere, baseNUMA)
	}
	near(t, "anywhere grow throughput", growAnywhere, 2.0*0.71/1.2*dataParallelEfficiency(2))
	near(t, "sameNUMA grow throughput", growNUMA, 2.0*dataParallelEfficiency(2))
}

func newTrainForTest() *FTTrainSimulator {
	unsetAll("TRAIN_APP_BUDGET", "TRAIN_APP_WORK_PER_EPOCH", "TRAIN_APP_SLO_WINDOW_TICKS", "TRAIN_APP_SLO_PENALTY",
		"TRAIN_APP_MISS_PENALTY_COEFF", "TRAIN_APP_MAX_TICKS", "TRAIN_APP_MAX_NODES")
	s := NewFTTrainSimulator(1)
	s.work2do, s.budget = s.workPepo, s.budgPepo
	s.State = FTTrainStateRunning
	s.types = []string{"A100", "H100"}
	return s
}

// Holding one H100 a train tenant is on track for its 40-work/98-tick
// epoch window, but its run goal (800 work in 750 ticks) needs more than one
// H100. The second node is worth its marginal throughput toward the run goal.
func TestTrainSecondNodeValuedForRunGoal(t *testing.T) {
	s := newTrainForTest()
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.Tick = 30
	if gap := s.Current_utility_gap(); gap != 0 {
		t.Fatalf("test premise: on track for the epoch, gap %.3f", gap)
	}
	c := s.Cold_start_time(EA.NodeSpec{})
	committed := s.Committed_work_per_time() // 1.0
	runGap := 800.0 - 720.0*committed
	projected := 2.0 * dataParallelEfficiency(2)
	delta := projected - committed
	closed := math.Min(runGap, delta*(720.0-c))
	near(t, "useful second H100", s.Useful_rate(EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}, "GROW"), closed/(c+closed/delta))
	// ahead of the run goal: a further node is worth nothing
	s.epochs = 1
	near(t, "useful when run on track", s.Useful_rate(EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}, "GROW"), 0)
}

// A node held for the run goal is valued for it on SHRINK even between epochs
// (no epoch progress at risk, epoch window on track).
func TestTrainShrinkValuesRunGap(t *testing.T) {
	s := newTrainForTest()
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}, "H100_0002": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}, "H100_0002": {}}
	s.Tick = 100
	if u := s.Useful_rate(EA.NodeSpec{NodeType: "H100_0002"}, "SHRINK"); u <= 0 {
		t.Fatalf("second H100 needed for the run goal, SHRINK useful %.3f", u)
	}
}

// The planner asks for ONE node, the cheapest that reaches the run goal (rule 1), and only
// at a scope that shows a free node; topology-oblivious tenants ask only at
// the root scope.
func TestTrainPlanGrowthOneNodeByCost(t *testing.T) {
	books := map[string]EA.OrderBook{
		"H100|Anywhere|": ask(0.5), "A100|Anywhere|": ask(0.3),
		"H100|ScaleUp|H100_0001": ask(0.5), "H100|SameSocket|H100_0001": ask(0.5),
		"H100|ScaleOut|H100_0001": ask(0.5), "H100|SameNUMA|H100_0001": {}, // the held node only
	}
	m, api := newFakeMarket(t, books)
	s := newTrainForTest()
	s.eaapi = api
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.Tick = 30
	if !s.planGrowth(context.Background()) || len(m.grows) != 1 || s.grow_blk != 1 {
		t.Fatalf("want one grow, got %+v grow_blk=%d", m.grows, s.grow_blk)
	}
	// oblivious: both a second H100 (0.5) and an A100 (0.3) reach the run goal;
	// the A100 is cheaper in total (rule 1)
	if g := m.grows[0]; g.NodeType != "A100" || g.Locality != trainLocalityAnywhere {
		t.Fatalf("oblivious tenant: want A100 Anywhere, got %+v", g)
	}
	if s.desiredTypeCounts["A100"] != 1 || !s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatalf("held and planned nodes stay protected: %v", s.desiredTypeCounts)
	}
	// pending: no second request
	s.planGrowth(context.Background())
	if len(m.grows) != 1 {
		t.Fatalf("grow pending: want no new request, got %+v", m.grows)
	}

	// topology-aware: the in-domain scope that shows a free node is believed
	// faster, so it finishes sooner and costs less in total than the A100;
	// SameNUMA (no free node) is never pinned.
	m.grows = nil
	s.grow_blk = 0
	s.topologyAware = true
	s.planGrowth(context.Background())
	if len(m.grows) != 1 || m.grows[0].Locality != trainLocalitySameSocket || m.grows[0].RelTo != "H100_0001" {
		t.Fatalf("aware tenant: want H100 SameSocket rel H100_0001, got %+v", m.grows)
	}
}

func TestTrainPlanGrowthStopsAtCapAndWhenOnTrack(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(0.5), "A100|Anywhere|": ask(0.3)})
	s := newTrainForTest()
	s.eaapi = api
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}, "H100_0002": {}, "A100_0001": {}, "A100_0002": {}})
	if s.planGrowth(context.Background()) || len(m.grows) != 0 {
		t.Fatalf("at the node cap: want no request, got %+v", m.grows)
	}
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.epochs = 1 // 40 work left, one H100 does it
	if s.planGrowth(context.Background()) || len(m.grows) != 0 || s.nextGrowCheck != s.Tick+trainRecheckTicks {
		t.Fatalf("run on track: want no request, got %+v", m.grows)
	}
}

// At a checkpoint with 180 work left and 187 ticks to its horizon, a train on
// two H100s still needs its second node: one H100 does 187 > 180, but the
// loss gap counts the restart of the remaining node (25 ticks). Far enough
// ahead it is not needed.
func TestTrainShrinkCountsRestartAfterLoss(t *testing.T) {
	t.Setenv("TRAIN_APP_MAX_TICKS", "360")
	t.Setenv("TRAIN_APP_WORK_PER_EPOCH", "20")
	s := NewFTTrainSimulator(1)
	s.work2do, s.budget = s.workPepo, s.budgPepo
	s.State = FTTrainStateRunning
	s.types = []string{"H100"}
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}, "H100_0002": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}, "H100_0002": {}}
	s.epochs = 9 // 180 work left
	s.Tick = 173 // 187 ticks left
	if u := s.Useful_rate(EA.NodeSpec{NodeType: "H100_0002"}, "SHRINK"); u <= 0 {
		t.Fatalf("one H100 needs 25 + 180 > 187 ticks: second H100 still needed, SHRINK useful %.3f", u)
	}
	s.Tick = 100 // 260 ticks left: 25 + 180 fits, the node is not needed for the run
	if u := s.Useful_rate(EA.NodeSpec{NodeType: "H100_0002"}, "SHRINK"); u != 0 {
		t.Fatalf("far enough ahead: want 0, got %.3f", u)
	}
}

// Consolidation: an aware tenant holding a co-located pair and two stranded
// nodes (each believed in another scale-up domain) gives the two up for a
// co-located pair when only that finishes by the horizon. It probes with one
// Anywhere node, asks for the probe's socket partner, and releases the
// stranded nodes when the partner arrives.
func consolidationSetup(t *testing.T, aware bool, maxTicks int, books map[string]EA.OrderBook) (*fakeMarket, *FTTrainSimulator) {
	all := map[string]EA.OrderBook{"H100|Anywhere|": ask(0.5)}
	for _, n := range []string{"H100_0001", "H100_0002", "H100_0003", "H100_0005", "H100_0007", "H100_0008"} {
		all[n+"||"] = rent(0.5)
	}
	for k, v := range books {
		all[k] = v
	}
	m, api := newFakeMarket(t, all)
	s := newTrainForTest()
	s.eaapi = api
	s.types = []string{"H100"}
	s.topologyAware = aware
	s.maxTicks = maxTicks
	s.cluster.nodes = map[string]NodeInfo{ // what the tenant believes (the scopes it asked for)
		"H100_0001": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 1},
		"H100_0002": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 2},
		"H100_0003": {ScaleOutID: 0, ScaleUpID: 1, SocketID: 1, NumaID: 3},
		"H100_0005": {ScaleOutID: 0, ScaleUpID: 2, SocketID: 2, NumaID: 4},
	}
	s.deployedNodes = map[string]struct{}{"H100_0001": {}, "H100_0002": {}, "H100_0003": {}, "H100_0005": {}}
	s.setDesiredTypeCounts([]string{"H100", "H100", "H100", "H100"})
	return m, s
}

func TestTrainConsolidatesStrandedNodes(t *testing.T) {
	// 800 work: stay (pair + 2 stranded, 2.97/tick) needs 269 ticks; two pairs
	// (3.48/tick) 25 + 230 = 255. Horizon 262: only consolidating finishes.
	m, s := consolidationSetup(t, true, 262, map[string]EA.OrderBook{"H100|SameSocket|H100_0007": ask(0.5)})
	if got := s.strandedNodes(context.Background()); len(got) != 2 || got[0] != "H100_0003" || got[1] != "H100_0005" {
		t.Fatalf("stranded: want [H100_0003 H100_0005], got %v", got)
	}
	s.considerConsolidation(context.Background())
	if len(m.grows) != 1 || m.grows[0].Locality != trainLocalityAnywhere || s.consolStage != 1 || s.grow_blk != 1 {
		t.Fatalf("want one Anywhere probe, got %+v (stage %d)", m.grows, s.consolStage)
	}
	s.cluster.nodes["H100_0007"] = s.buildNodeInfoForEvent(trainLocalityAnywhere, "")
	s.grow_blk--
	s.advanceConsolidation(context.Background(), "H100_0007", trainLocalityAnywhere, "")
	if len(m.grows) != 2 || m.grows[1].Locality != trainLocalitySameSocket || m.grows[1].RelTo != "H100_0007" || s.consolStage != 2 {
		t.Fatalf("probe with a free partner: want SameSocket rel H100_0007, got %+v", m.grows)
	}
	s.cluster.nodes["H100_0008"] = s.buildNodeInfoForEvent(trainLocalitySameSocket, "H100_0007")
	s.advanceConsolidation(context.Background(), "H100_0008", trainLocalitySameSocket, "H100_0007")
	if len(m.shrink) != 2 || m.shrink[0] != "H100_0003" || m.shrink[1] != "H100_0005" || s.consolStage != 0 {
		t.Fatalf("partner arrived: want H100_0003 and H100_0005 released, got %v", m.shrink)
	}
}

func TestTrainConsolidationProbeWithoutPartnerIsReleased(t *testing.T) {
	m, s := consolidationSetup(t, true, 262, nil) // no SameSocket book shows a free node
	s.considerConsolidation(context.Background())
	s.cluster.nodes["H100_0007"] = s.buildNodeInfoForEvent(trainLocalityAnywhere, "")
	s.grow_blk--
	s.advanceConsolidation(context.Background(), "H100_0007", trainLocalityAnywhere, "")
	if len(m.shrink) != 1 || m.shrink[0] != "H100_0007" || s.consolStage != 0 || s.consolNotUntil != s.Tick+growAvoidTicks {
		t.Fatalf("no free partner: want the probe released and no probe for %d ticks, got %v (stage %d)", growAvoidTicks, m.shrink, s.consolStage)
	}
	s.considerConsolidation(context.Background())
	if len(m.grows) != 1 {
		t.Fatalf("within growAvoidTicks: want no new probe, got %+v", m.grows)
	}
}

func TestTrainConsolidationNeedsGainAndAwareness(t *testing.T) {
	// 40 work left: staying (13.5 ticks) costs less than the restart (25 ticks).
	m, s := consolidationSetup(t, true, 750, nil)
	s.epochs = 1
	s.considerConsolidation(context.Background())
	if len(m.grows) != 0 {
		t.Fatalf("40 work left: want no consolidation, got %+v", m.grows)
	}
	// 800 work and time to spare: two pairs finish sooner, so they cost less
	// in rent than staying, restart included (rule 1 takes the cheapest).
	m1, s1 := consolidationSetup(t, true, 750, nil)
	s1.considerConsolidation(context.Background())
	if len(m1.grows) != 1 {
		t.Fatalf("800 work: want a probe, got %+v", m1.grows)
	}
	// Topology-oblivious: the same rule, but it values types only, so no node is stranded.
	m2, s2 := consolidationSetup(t, false, 262, nil)
	s2.considerConsolidation(context.Background())
	if len(s2.strandedNodes(context.Background())) != 0 || len(m2.grows) != 0 {
		t.Fatalf("oblivious: want no stranded node and no consolidation, got %v %+v", s2.strandedNodes(context.Background()), m2.grows)
	}
}

// Two nodes taken in one alternative set both count their type's rate.
func TestAltSetOptionCountsEveryTakenNode(t *testing.T) {
	_, s := consolidationSetup(t, false, 750, nil)
	any := EA.NodeSpec{NodeType: "H100", Locality: trainLocalityAnywhere}
	o := s.altSetOption(context.Background(), []string{"H100_0003", "H100_0005"}, []EA.NodeSpec{any, any})
	near(t, "oblivious belief, 4 H100", o.rate, 4*dataParallelEfficiency(4))
}

func TestTrainScaleOutFactorKnob(t *testing.T) {
	t.Setenv("TRAIN_APP_SCALEOUT_FACTOR", "")
	near(t, "default (Tiresias, RDMA)", trainScaleOutFactor(), 0.71)
	t.Setenv("TRAIN_APP_SCALEOUT_FACTOR", "0.41")
	near(t, "Gandiva, 40G without RDMA", trainScaleOutFactor(), 0.41)
	t.Setenv("TRAIN_APP_SCALEOUT_FACTOR", "1.5")
	near(t, "out of range", trainScaleOutFactor(), 0.71)
}

// A lone node whose partner is held, on a network where a node in another
// domain is worth less than none (0.41): the tenant cannot grow, so it gives
// the node up for a co-located pair when only that finishes.
func TestTrainLoneStrandedNodeConsolidates(t *testing.T) {
	m, s := consolidationSetup(t, true, 750, nil)
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 1}}
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.setDesiredTypeCounts([]string{"H100"})
	if got := s.strandedNodes(context.Background()); len(got) != 1 {
		t.Fatalf("lone node without a free partner: want stranded, got %v", got)
	}
	s.considerConsolidation(context.Background())
	if len(m.grows) != 1 || m.grows[0].Locality != trainLocalityAnywhere {
		t.Fatalf("want an Anywhere probe, got %+v", m.grows)
	}
	// With a free partner it is not stranded (growth takes the partner).
	m2, s2 := consolidationSetup(t, true, 750, map[string]EA.OrderBook{"H100|SameSocket|H100_0001": ask(0.5)})
	s2.cluster.nodes = map[string]NodeInfo{"H100_0001": {ScaleOutID: 0, ScaleUpID: 0, SocketID: 0, NumaID: 1}}
	s2.deployedNodes = map[string]struct{}{"H100_0001": {}}
	if got := s2.strandedNodes(context.Background()); len(got) != 0 || len(m2.grows) != 0 {
		t.Fatalf("free partner: want not stranded, got %v", got)
	}
}

// Only the node asked for moves a consolidation on: an
// A100 (or any other node) that arrives while the partner is pending must not
// complete it, and one that arrives instead of the probe must not be taken as
// the probe. A second failed probe waits twice as long.
func TestConsolidationIgnoresUnrelatedArrivals(t *testing.T) {
	m, s := consolidationSetup(t, true, 262, map[string]EA.OrderBook{"H100|SameSocket|H100_0007": ask(0.5)})
	s.considerConsolidation(context.Background())
	if s.consolStage != 1 {
		t.Fatalf("want a probe, stage %d", s.consolStage)
	}
	s.cluster.nodes["A100_0001"] = s.buildNodeInfoForEvent(trainLocalityAnywhere, "")
	s.advanceConsolidation(context.Background(), "A100_0001", trainLocalityAnywhere, "")
	if s.consolStage != 1 || s.consolProbe != "" || len(m.shrink) != 0 {
		t.Fatalf("A100 taken as the probe: stage %d probe %q shrink %v", s.consolStage, s.consolProbe, m.shrink)
	}
	s.cluster.nodes["H100_0007"] = s.buildNodeInfoForEvent(trainLocalityAnywhere, "")
	s.advanceConsolidation(context.Background(), "H100_0007", trainLocalityAnywhere, "")
	if s.consolStage != 2 {
		t.Fatalf("probe H100_0007 with a free partner: want stage 2, got %d", s.consolStage)
	}
	for _, ev := range [][3]string{
		{"A100_0002", trainLocalityAnywhere, ""},            // another type
		{"H100_0009", trainLocalityAnywhere, ""},            // same type, not the partner request
		{"H100_0010", trainLocalitySameSocket, "H100_0001"}, // SameSocket to another node
	} {
		s.cluster.nodes[ev[0]] = s.buildNodeInfoForEvent(ev[1], ev[2])
		s.advanceConsolidation(context.Background(), ev[0], ev[1], ev[2])
		if s.consolStage != 2 || len(m.shrink) != 0 {
			t.Fatalf("%v completed the consolidation: stage %d shrink %v", ev, s.consolStage, m.shrink)
		}
	}
	s.cluster.nodes["H100_0008"] = s.buildNodeInfoForEvent(trainLocalitySameSocket, "H100_0007")
	s.advanceConsolidation(context.Background(), "H100_0008", trainLocalitySameSocket, "H100_0007")
	if s.consolStage != 0 || len(m.shrink) != 2 {
		t.Fatalf("partner arrived: want the stranded nodes released, got %v", m.shrink)
	}
}

func TestConsolidationFailedProbesBackOff(t *testing.T) {
	_, s := consolidationSetup(t, true, 262, nil)
	for k, want := range []int{growAvoidTicks, 2 * growAvoidTicks} {
		s.consolStage, s.consolGive = 1, []string{"H100_0003", "H100_0005"}
		s.cluster.nodes["H100_0007"] = s.buildNodeInfoForEvent(trainLocalityAnywhere, "")
		s.advanceConsolidation(context.Background(), "H100_0007", trainLocalityAnywhere, "")
		delete(s.cluster.nodes, "H100_0007")
		if s.consolNotUntil != s.Tick+want {
			t.Fatalf("failed probe %d: want wait %d, got %d", k+1, want, s.consolNotUntil-s.Tick)
		}
	}
}

package fsms

import (
	"context"
	"math"
	"testing"
	"time"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

func posted(p float64, free bool) EA.OrderBook {
	b := EA.OrderBook{Rent: p, Posted: p}
	if free {
		b.BestAsk = p
	}
	return b
}

// Rule 1 on its own: finishing first, then total cost; else most work.
func TestChoosePlanDeadlineFirstThenCost(t *testing.T) {
	stay := planOption{stay: true, available: true, priced: true}
	fast := planOption{spec: EA.NodeSpec{NodeType: "H100"}, cold: 80, rate: 1.0, spendRate: 1.43, available: true, priced: true}
	slow := planOption{spec: EA.NodeSpec{NodeType: "A100"}, cold: 80, rate: 0.6, spendRate: 0.86, available: true, priced: true}
	// 400 work in 720 ticks: only H100 finishes (A100 needs 747)
	if i := choosePlan([]planOption{stay, slow, fast}, 400, 720, 892, nil); i != 2 {
		t.Fatalf("want H100 (the only one that finishes), got %d", i)
	}
	// 200 work: both finish; A100 is cheaper in total (0.86*413 = 355 < 1.43*280 = 400)
	if i := choosePlan([]planOption{stay, fast, slow}, 200, 720, 892, nil); i != 2 {
		t.Fatalf("want A100 (both finish, cheaper), got %d", i)
	}
	// nothing finishes (100 ticks left): most work within the budget
	if i := choosePlan([]planOption{stay, slow, fast}, 400, 100, 892, nil); i != 2 {
		t.Fatalf("want H100 (most work), got %d", i)
	}
	// on track: stay
	on := planOption{stay: true, rateCold: 1, rate: 1, spendRate: 1.43, available: true, priced: true}
	if i := choosePlan([]planOption{on, slow, fast}, 300, 400, 892, nil); i != 0 {
		t.Fatalf("on track: want stay, got %d", i)
	}
	// an unaffordable finishing option does not count as finishing; it still
	// does the most work the budget pays for (200 / 1.43 = 140 ticks, 60 work)
	if i := choosePlan([]planOption{stay, fast}, 400, 720, 200, nil); i != 1 {
		t.Fatalf("budget 200: H100 still does the most work, got %d", i)
	}
	// only the cheaper type finishes within the budget (A100 355 <= 380 <
	// H100 400): it is chosen, so the one-tick posted-price acceptance buys
	// the A100, not the H100
	if i := choosePlan([]planOption{stay, fast, slow}, 200, 720, 380, nil); i != 2 {
		t.Fatalf("budget 380: want A100 (the only one that finishes within budget), got %d", i)
	}
	// a budget that pays only for the cold start gets no work: stay
	if i := choosePlan([]planOption{stay, fast}, 400, 720, 100, nil); i != 0 {
		t.Fatalf("budget 100: want stay, got %d", i)
	}
	if f := fast.finishTicks(400); math.Abs(f-480) > 1e-9 {
		t.Fatalf("finishTicks: want 480, got %.1f", f)
	}
}

// Batch alone on an empty cluster takes an H100 again (A100 cannot finish
// 400 work by its deadline), in LaissezCloud and under a posted price.
func TestBatchAloneTakesTheNodeThatFinishes(t *testing.T) {
	for name, books := range map[string]map[string]EA.OrderBook{
		"lfc opening asks": {"H100|Anywhere|": ask(1.0), "A100|Anywhere|": ask(0.6)},
		"lfc floor":        {"H100|Anywhere|": ask(0.5), "A100|Anywhere|": ask(0.3)},
		"posted":           {"H100|Anywhere|": posted(1.43, true), "A100|Anywhere|": posted(0.86, true)},
	} {
		m, api := newFakeMarket(t, books)
		s := newBatchForTest()
		s.eaapi = api
		s.clusterMustGrow(context.Background())
		if len(m.grows) != 1 || m.grows[0].NodeType != "H100" {
			t.Fatalf("%s: want one H100 request, got %+v", name, m.grows)
		}
	}
}

// Under a posted price with every H100 taken, an H100 cannot be had now; batch
// takes the A100 (the most work it can get) instead of waiting.
func TestBatchTakesFreeA100WhenNoH100IsFree(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": posted(1.43, false), "A100|Anywhere|": posted(0.86, true)})
	s := newBatchForTest()
	s.eaapi = api
	s.clusterMustGrow(context.Background())
	if len(m.grows) != 1 || m.grows[0].NodeType != "A100" {
		t.Fatalf("want A100, got %+v", m.grows)
	}
}

// On track: no request.
func TestBatchGrowsNothingWhenOnTrack(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(0.5), "A100|Anywhere|": ask(0.3), "H100_0001||": rent(0.5)})
	s := newBatchForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s.clusterMustGrow(context.Background())
	if len(m.grows) != 0 {
		t.Fatalf("on track: want no request, got %+v", m.grows)
	}
}

// Trade down: holding an H100 whose rent has risen, with slack left, batch
// moves to an A100 that still finishes in time and costs less in total.
// Back up: on an A100 that can no longer finish, batch moves to an H100.
func TestBatchTradesDownWhenAheadAndBackWhenNeeded(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": rent(3.0), "A100|Anywhere|": ask(0.3), "H100_0001||": rent(3.0),
	})
	s := newBatchForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s.work2do, s.deadline = 200, 600 // A100: 80 + 333 = 413 <= 600
	s.considerMove(context.Background())
	if len(m.grows) != 1 || m.grows[0].NodeType != "A100" || s.swapFrom != "H100_0001" {
		t.Fatalf("trade down: want a move to A100, got %+v (swapFrom %q)", m.grows, s.swapFrom)
	}

	m2, api2 := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": ask(0.5), "A100|Anywhere|": rent(0.3), "A100_0001||": rent(0.3),
	})
	s2 := newBatchForTest()
	s2.eaapi = api2
	s2.cluster.nodes = map[string]NodeInfo{"A100_0001": {}}
	s2.work2do, s2.deadline = 300, 400 // A100 needs 500 > 400; H100 needs 80 + 300 = 380
	s2.considerMove(context.Background())
	if len(m2.grows) != 1 || m2.grows[0].NodeType != "H100" {
		t.Fatalf("back up: want a move to H100, got %+v", m2.grows)
	}

	// no reason to move: H100 at the floor with no rise
	m3, api3 := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": rent(0.5), "A100|Anywhere|": ask(0.3), "H100_0001||": rent(0.5),
	})
	s3 := newBatchForTest()
	s3.eaapi = api3
	s3.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s3.work2do, s3.deadline = 200, 600
	s3.considerMove(context.Background())
	if len(m3.grows) != 0 {
		t.Fatalf("restart makes the A100 dearer: want no move, got %+v", m3.grows)
	}
}

func TestUrgentPrice(t *testing.T) {
	near(t, "on time", urgentPrice(2, 1, 0), 2)
	near(t, "ahead", urgentPrice(2, 0.5, 10), 1)
	near(t, "behind, budget allows", urgentPrice(2, 1.5, 10), 3)
	near(t, "behind, capped by budget", urgentPrice(2, 3, 4), 4)
	near(t, "behind, cap below value keeps value", urgentPrice(2, 3, 1), 2)
	near(t, "urgency", urgencyOf(480, 720), 480.0/720)
	if !math.IsInf(urgencyOf(1, 0), 1) {
		t.Fatal("no time left: urgency +Inf")
	}
}

// Batch's bid follows urgency: alone on an empty cluster it needs 480 of 720
// ticks, so it bids 2/3 of its value; holding an H100 with the deadline
// close it bids more, up to what the budget pays.
func TestBatchBidFollowsUrgency(t *testing.T) {
	s := newBatchForTest()
	h := EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}
	value := s.Value_per_work() * s.Useful_rate(h, "GROW")
	near(t, "urgency empty", s.Urgency(), 480.0/720)
	near(t, "bid ahead", s.UrgentBid(h, "GROW"), value*480/720)

	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s.work2do, s.deadline, s.budget, s.lastRent = 300, 200, 892, 1.0
	value = s.Value_per_work() * s.Useful_rate(h, "GROW")
	if value <= 0 {
		t.Fatal("test premise: a second H100 is useful when behind")
	}
	u := s.Urgency()
	near(t, "urgency behind", u, 1.5)
	near(t, "bid behind", s.UrgentBid(h, "GROW"), min(value*u, max(value, 892.0/float64(s.Hold_ticks(h))-1.0)))
	if s.UrgentBid(h, "GROW") <= value {
		t.Fatalf("behind: bid %.3f should exceed value %.3f", s.UrgentBid(h, "GROW"), value)
	}
}

func TestTrainBidFollowsUrgency(t *testing.T) {
	s := newTrainForTest()
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}})
	h := EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}
	value := s.Value_per_work() * s.Useful_rate(h, "GROW")
	u := s.Urgency()
	if u <= 1 || value <= 0 {
		t.Fatalf("test premise: one H100 is behind the run goal (u=%.3f value=%.3f)", u, value)
	}
	if b := s.UrgentBid(h, "GROW"); b <= value || b > value*u+1e-9 {
		t.Fatalf("behind: bid %.3f should be above value %.3f and at most value*u %.3f", b, value, value*u)
	}
}

// Rule 3: batch pauses only when it still finishes after two restarts.
func TestBatchCanPauseOnlyWhenFarEnoughAhead(t *testing.T) {
	s := newBatchForTest()
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s.work2do, s.deadline = 400, 720 // 400 + 160 <= 720
	if !s.CanPause() {
		t.Fatal("400 work at 1.0 with 720 ticks left: can pause")
	}
	s.deadline = 500 // 400 + 160 > 500
	if s.CanPause() {
		t.Fatal("500 ticks left: cannot pause")
	}
	s.cluster.nodes = map[string]NodeInfo{}
	s.deadline = 720
	if s.CanPause() {
		t.Fatal("holding nothing: nothing to pause")
	}
}

func TestAppStartDelayOffByDefault(t *testing.T) {
	t.Setenv("LFC_SIM_TICK_MS", "100")
	for _, p := range []string{"BATCH", "TRAIN", "INFER"} {
		t.Setenv(p+"_APP_START_TICK", "")
		if d := appStartDelay(p, 3); d != 3*time.Second {
			t.Fatalf("%s unset: want the seeded 3s, got %v", p, d)
		}
		t.Setenv(p+"_APP_START_TICK", "150")
		if d := appStartDelay(p, 3); d != 3*time.Second+15*time.Second {
			t.Fatalf("%s 150 ticks: want 18s, got %v", p, d)
		}
	}
}

// Every H100 held by others and none priced in the type book (the holder's
// value is private): batch that lost its H100 counts one at its own bid, takes
// a free A100 now instead of idling, and asks for the H100 as a replacement.
func TestBatchContinuesOnA100WhileH100Held(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": {}, "A100|Anywhere|": ask(0.3), "A100_0001||": rent(0.3)})
	s := newBatchForTest()
	s.eaapi = api
	s.work2do, s.deadline = 322, 561 // A100 alone: 80 + 537 > 561; H100: 402
	s.clusterMustGrow(context.Background())
	if len(m.grows) != 1 || m.grows[0].NodeType != "A100" {
		t.Fatalf("want A100 now, got %+v", m.grows)
	}
	s.grow_blk = false
	s.cluster.nodes = map[string]NodeInfo{"A100_0001": {}}
	s.nextGrowCheck = 0
	s.deadline = 500 // later: the A100 alone no longer finishes (537), an H100 does (402)
	s.considerMove(context.Background())
	if len(m.grows) != 2 || m.grows[1].NodeType != "H100" || s.swapFrom != "A100_0001" {
		t.Fatalf("want an H100 requested to replace the A100, got %+v (swapFrom %q)", m.grows, s.swapFrom)
	}
	// with only the held type in the cluster, it bids for it
	m2, api2 := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": {}})
	s2 := newBatchForTest()
	s2.eaapi = api2
	s2.clusterMustGrow(context.Background())
	if len(m2.grows) != 1 || m2.grows[0].NodeType != "H100" {
		t.Fatalf("only H100 (unpriced): want H100, got %+v", m2.grows)
	}
}

// A pending request rule 1 would no longer make is withdrawn at the timeout;
// one it would still make keeps its place, also with no free node (FCFS).
func TestBatchStillWanted(t *testing.T) {
	_, api := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": posted(1.43, false), "A100|Anywhere|": posted(0.86, false),
	})
	s := newBatchForTest()
	s.eaapi = api
	s.lastGrowKey = "H100|Anywhere|"
	if !s.stillWanted(context.Background()) {
		t.Fatal("queued H100, the only option that finishes: keep waiting")
	}
	s.lastGrowKey = "A100|Anywhere|"
	if !s.stillWanted(context.Background()) {
		t.Fatal("queued A100 with no H100 free: still the most work it can get")
	}
	_, api2 := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": posted(1.43, true), "A100|Anywhere|": posted(0.86, false),
	})
	s.eaapi = api2
	if s.stillWanted(context.Background()) {
		t.Fatal("queued A100, which cannot finish, while an H100 is free: withdraw")
	}
}

// The bid for a node rule 1 requested is at least the price it planned with.
func TestBatchBidsAtLeastThePlannedPrice(t *testing.T) {
	_, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": {}, "A100|Anywhere|": ask(0.6), "A100_0001||": rent(0.3)})
	s := newBatchForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"A100_0001": {}}
	s.work2do, s.deadline = 300, 450 // one A100: 500 > 450; two: 80 + 250 = 330
	s.clusterMustGrow(context.Background())
	a := EA.NodeSpec{NodeType: "A100", Locality: "Anywhere"}
	if !s.grow_blk || s.UrgentBid(a, "GROW") < 0.6 {
		t.Fatalf("want a request bid at >= 0.6, got grow_blk=%t bid %.3f", s.grow_blk, s.UrgentBid(a, "GROW"))
	}
}

// Move within a type: the operator raises the floor of the held node's row
// (power); an H100 in another row is free at a lower price. Batch asks for an
// H100 Anywhere (filled by the cheapest free one) when that, restart included,
// still finishes in time and costs less in total; with the two prices close
// the restart is not worth it.
func TestBatchMovesWithinTypeToCheaperNode(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": ask(1.65), "H100_0001||": rent(2.4),
	})
	s := newBatchForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s.work2do, s.deadline = 3000, 5000
	s.considerMove(context.Background())
	if len(m.grows) != 1 || m.grows[0].NodeType != "H100" || s.swapFrom != "H100_0001" {
		t.Fatalf("want a move H100_0001 -> H100 Anywhere, got %+v (swapFrom %q)", m.grows, s.swapFrom)
	}

	m2, api2 := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": ask(1.60), "H100_0001||": rent(1.62),
	})
	s2 := newBatchForTest()
	s2.eaapi = api2
	s2.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s2.work2do, s2.deadline = 3000, 5000
	s2.considerMove(context.Background())
	if len(m2.grows) != 0 {
		t.Fatalf("1.60 vs 1.62: the restart costs more than it saves, want no move, got %+v", m2.grows)
	}
}

// Rule 3 is a pause: after giving a node up while ahead, the tenant does not
// take that type again at the release price or above while it stays ahead.
func TestPauseMemo(t *testing.T) {
	var p pauseMemo
	p.note("H100_0001", 0.82)
	if !p.blocks("H100", 0.82, 0.7) || !p.blocks("H100", 0.9, 0.7) {
		t.Fatal("ahead, price at or above the release price: blocked")
	}
	if p.blocks("A100", 0.3, 0.7) {
		t.Fatal("another type is not blocked")
	}
	if p.blocks("H100", 0.5, 0.7) || p.blocks("H100", 0.9, 0.7) {
		t.Fatal("a lower price reopens the type")
	}
	p.note("H100", 0.82)
	if p.blocks("H100", 0.9, 1.1) {
		t.Fatal("no longer ahead: open")
	}
}

// Train ahead with its rent above its value notes a pause and does not buy the
// same type back at that price.
func TestTrainDoesNotRebuyAfterPause(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(0.82), "A100|Anywhere|": {}})
	s := newTrainForTest()
	s.eaapi = api
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.epochs = 8 // 320 work: one H100 needs 320 of 750, ahead
	s.paused.note("H100", 0.82)
	s.planGrowth(context.Background())
	for _, g := range m.grows {
		if g.NodeType == "H100" {
			t.Fatalf("paused at 0.82: want no H100 request at 0.82, got %+v", m.grows)
		}
	}
}

// The keep/sell side uses the value the buy side used: a node the plan bought
// at a rent is not sold while the rent stays at or below it; above it, rule 3
// may give it up.
func TestTrainKeepsNodeAtTheRentThePlanAccepted(t *testing.T) {
	s := newTrainForTest()
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}, "H100_0002": {}})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}, "H100_0002": {}}
	s.Tick = 200 // behind with one node, so the second node is useful
	n := EA.NodeSpec{NodeType: "H100_0002"}
	if s.Useful_rate(n, "SHRINK") <= 0 {
		t.Fatal("test premise: the second node is useful")
	}
	s.planned.set("H100", 0.82)
	for _, rent := range []float64{0.5, 0.82, 0.82} {
		if p := s.CalcNodePrice(n, EA.OrderBook{BestBid: rent, Rent: rent}, "SHRINK"); p < rent {
			t.Fatalf("rent %.2f within the accepted 0.82: ask %.3f would sell", rent, p)
		}
	}
	s.accepted.forget("H100_0002")
	s.planned.reset()
	if !s.accepted.keep("H100_0002", 0.5, 0) || s.accepted.keep("H100_0002", 2.4, 0) {
		t.Fatal("first seen at 0.5: keep at 0.5, not at 2.4")
	}
}

// A request that keeps waiting is moved to a free node of another type when
// rule 1 prefers it; never to a taken node, never to the waiting type, and
// not when staying is better.
func TestRedirectWaiting(t *testing.T) {
	idle := planOption{stay: true, available: true, priced: true}
	h100 := planOption{spec: EA.NodeSpec{NodeType: "H100"}, cold: 80, rate: 1.0, spendRate: 0.5, available: true, priced: true, free: true}
	a100 := planOption{spec: EA.NodeSpec{NodeType: "A100"}, cold: 80, rate: 0.6, spendRate: 0.3, available: true, priced: true, free: true}
	// idle, waiting for A100, an H100 is free and finishes: take it
	if i := redirectWaiting([]planOption{idle, a100, h100}, "A100", 585, 1500, 1150); i != 2 {
		t.Fatalf("want redirect to free H100, got %d", i)
	}
	// the H100 is taken (no ask): keep waiting
	taken := h100
	taken.free = false
	if i := redirectWaiting([]planOption{idle, a100, taken}, "A100", 585, 1500, 1150); i != -1 {
		t.Fatalf("taken H100: want keep waiting, got %d", i)
	}
	// only the waiting type is free: keep waiting (no cancel-and-re-request)
	if i := redirectWaiting([]planOption{idle, a100}, "A100", 585, 1500, 1150); i != -1 {
		t.Fatalf("waiting type only: want -1, got %d", i)
	}
	// already running and on track (waiting for an extra node): stay
	on := planOption{stay: true, rateCold: 1, rate: 1, spendRate: 0.5, available: true, priced: true}
	if i := redirectWaiting([]planOption{on, a100, h100}, "A100", 300, 1000, 1150); i != -1 {
		t.Fatalf("on track: want -1, got %d", i)
	}
	// unaffordable free node that does no work within the budget: keep waiting
	if i := redirectWaiting([]planOption{idle, h100}, "A100", 585, 1500, 30); i != -1 {
		t.Fatalf("budget pays only the cold start: want -1, got %d", i)
	}
}

// Under a posted price with every node taken, a tenant that needs a node
// queues for the option rule 1 would pick; a tenant whose stay finishes does
// not queue; an option that can be had now still wins.
func TestChoosePlanQueuesWhenNothingIsFree(t *testing.T) {
	idle := planOption{stay: true, available: true, priced: true}
	takenH := planOption{spec: EA.NodeSpec{NodeType: "H100"}, cold: 25, rate: 1.905, spendRate: 2.86, priced: true}
	takenA := planOption{spec: EA.NodeSpec{NodeType: "A100"}, cold: 25, rate: 0.9, spendRate: 1.72, priced: true}
	if i := choosePlan([]planOption{idle, takenA, takenH}, 400, 360, 967, nil); i != 2 {
		t.Fatalf("idle and nothing free: want to queue for H100 (the one that finishes), got %d", i)
	}
	on := planOption{stay: true, rateCold: 1, rate: 1, spendRate: 1.43, available: true, priced: true}
	if i := choosePlan([]planOption{on, takenH}, 300, 400, 967, nil); i != 0 {
		t.Fatalf("stay finishes: want stay, got %d", i)
	}
	freeA := takenA
	freeA.available = true
	if i := choosePlan([]planOption{idle, freeA, takenH}, 300, 400, 967, nil); i != 1 {
		t.Fatalf("a free node that finishes beats queueing, got %d", i)
	}
}

func TestCanReturn(t *testing.T) {
	// batch giving up an H100 at 2.475 with 716 budget left for 389 work at
	// rate 1 (cold 80) and 629 ticks.
	if canReturn(2.475, 716, 389, 629, 1, 80) {
		t.Fatal("716 cannot pay 2.475 for 469 ticks and 629 < 2x389+160: no pause")
	}
	if !canReturn(1.0, 716, 389, 629, 1, 80) {
		t.Fatal("716 pays 1.0 for 469 ticks: may pause")
	}
	// 1900 ticks left for 580 work: time for the spike to pass
	if !canReturn(2.5, 1100, 580, 1900, 1, 80) {
		t.Fatal("1900 >= 2x580+160: may pause")
	}
	if !canReturn(5, 0, 0, 0, 0, 80) {
		t.Fatal("nothing left to do: may pause")
	}
}

// Train gives up a planned node for a cheaper free node of the same type when
// the saving over the rest of the run exceeds the restart (cold start plus the
// epoch progress redone) and the goal is still reached; it releases the old
// node only when the replacement arrives. No move when the saving is smaller
// than the restart, nor under a posted price (all nodes of a type cost the same).
func TestTrainMovesPlannedNodeToCheaperNode(t *testing.T) {
	setup := func(books map[string]EA.OrderBook) (*fakeMarket, *FTTrainSimulator) {
		m, api := newFakeMarket(t, books)
		s := newTrainForTest()
		s.eaapi = api
		s.types = []string{"H100"}
		s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
		s.deployedNodes = map[string]struct{}{"H100_0001": {}}
		s.setDesiredTypeCounts([]string{"H100"})
		s.epochs, s.epochProgress = 7, 10 // 270 work left, 750 ticks: on track
		return m, s
	}
	m, s := setup(map[string]EA.OrderBook{"H100|Anywhere|": ask(1.65), "H100_0001||": rent(2.4)})
	s.considerMove(context.Background())
	if len(m.grows) != 1 || m.grows[0].NodeType != "H100" || s.swapFrom != "H100_0001" || s.grow_blk != 1 {
		t.Fatalf("want a move H100_0001 -> H100 Anywhere, got %+v (swapFrom %q)", m.grows, s.swapFrom)
	}
	s.cluster.nodes["H100_0002"] = NodeInfo{}
	s.completeSwap(context.Background(), "H100_0002")
	if len(m.shrink) != 1 || m.shrink[0] != "H100_0001" || s.swapFrom != "" {
		t.Fatalf("replacement arrived: want H100_0001 released, got %v", m.shrink)
	}

	m2, s2 := setup(map[string]EA.OrderBook{"H100|Anywhere|": ask(1.60), "H100_0001||": rent(1.62)})
	s2.considerMove(context.Background())
	if len(m2.grows) != 0 {
		t.Fatalf("1.60 vs 1.62: the restart costs more than it saves, want no move, got %+v", m2.grows)
	}

	posted := EA.OrderBook{BestAsk: 1.43, BestBid: 1.43, Rent: 1.43, Posted: 1.43}
	m3, s3 := setup(map[string]EA.OrderBook{"H100|Anywhere|": posted, "H100_0001||": posted})
	s3.considerMove(context.Background())
	if len(m3.grows) != 0 {
		t.Fatalf("posted price: want no move, got %+v", m3.grows)
	}
}

// preferAltSet is the pairwise form: same decision for one alternative set.
func TestTrainPreferAltSet(t *testing.T) {
	_, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(1.65), "H100_0001||": rent(2.4)})
	s := newTrainForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.epochs, s.epochProgress = 7, 10
	alt, ok := s.preferAltSet(context.Background(), []string{"H100_0001"}, []EA.NodeSpec{{NodeType: "H100", Locality: trainLocalityAnywhere}})
	if !ok || alt.spendRate != 1.65 || alt.cold != 35 {
		t.Fatalf("want the cheaper set preferred (rent 1.65, restart 25+10), got %v %+v", ok, alt)
	}
	s.epochs = 1 // 30 work left: the restart is not repaid
	if _, ok := s.preferAltSet(context.Background(), []string{"H100_0001"}, []EA.NodeSpec{{NodeType: "H100", Locality: trainLocalityAnywhere}}); ok {
		t.Fatal("30 work left: want stay")
	}
}

// Every node an alternative set takes counts toward its throughput (the
// second and later candidates are named so nodeBaseType finds their type).
func TestAltSetOptionCountsAllTakenNodes(t *testing.T) {
	_, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(1.0), "H100_0001||": rent(1.0)})
	s := newTrainForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	any := EA.NodeSpec{NodeType: "H100", Locality: trainLocalityAnywhere}
	o := s.altSetOption(context.Background(), []string{"H100_0001"}, []EA.NodeSpec{any, any, any})
	near(t, "3 H100", o.rate, 3*dataParallelEfficiency(3))
}

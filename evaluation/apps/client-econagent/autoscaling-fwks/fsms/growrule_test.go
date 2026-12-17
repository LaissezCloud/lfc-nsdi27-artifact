package fsms

import (
	"math"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

func TestChooseGrowth(t *testing.T) {
	h100 := EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}
	opts := func(free bool, price float64) []planOption {
		return []planOption{
			{stay: true, rate: 1, spendRate: 1.43, available: true, priced: true},
			{spec: h100, price: price, cold: 80, rate: 1.35, spendRate: 1.43 + price, available: free, priced: true, free: free},
		}
	}
	const work, left = 600, 1500
	if i := chooseGrowth(opts(true, 1.43), work, left, 1800, nil); i != 0 {
		t.Fatalf("default: option %d, want stay", i)
	}
	t.Setenv("LFC_APP_GROW", "fastest")
	if i := chooseGrowth(opts(true, 1.43), work, left, 1800, nil); i != 1 {
		t.Fatalf("free node, enough budget: option %d, want the node", i)
	}
	if i := chooseGrowth(opts(false, 1.43), work, left, 1800, nil); i != 0 {
		t.Fatalf("no free node: option %d, want stay", i)
	}
	if i := chooseGrowth(opts(true, 1.43), work, left, 1200, nil); i != 0 {
		t.Fatalf("too expensive: option %d, want stay", i)
	}
	if i := chooseGrowth(opts(true, 1.43), 100, left, 1800, nil); i != 0 {
		t.Fatalf("nearly done: option %d, want stay", i)
	}
}

func TestBatchSurplus(t *testing.T) {
	t.Setenv("LFC_APP_GROW", "fastest")
	old := batchScaleout
	batchScaleout = 0.71
	defer func() { batchScaleout = old }()
	s := NewBatchSLOSimulator(1, false)
	s.work2do, s.deadline = 600, 1500
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}, "H100_0002": {}}
	if r := s.Committed_work_per_time(); math.Abs(r-2*0.71/1.05) > 1e-9 {
		t.Fatalf("two nodes: %v", r)
	}
	n := EA.NodeSpec{NodeType: "H100_0002"}
	if !s.Surplus(n, "SHRINK") {
		t.Fatal("ahead of the deadline the second node is surplus")
	}
	s.deadline = 450 // now one node is not enough
	if s.Surplus(n, "SHRINK") {
		t.Fatal("behind, the second node is needed")
	}
	s.deadline = 1500
	s.cluster.nodes = map[string]NodeInfo{"H100_0001": {}}
	if s.Surplus(EA.NodeSpec{NodeType: "H100_0001"}, "SHRINK") {
		t.Fatal("the only node is needed")
	}
	if !s.Surplus(EA.NodeSpec{NodeType: "H100"}, "GROW") {
		t.Fatal("a second node makes the job faster")
	}
}

// Under a posted price the job requests its whole size at once; where the book
// shows demand it does not.
func TestExtraNodes(t *testing.T) {
	old := batchScaleout
	batchScaleout = 0.71
	defer func() { batchScaleout = old }()
	s := NewBatchSLOSimulator(1, false)
	s.work2do, s.deadline, s.budget, s.maxNodes = 600, 1850, 3439, 4
	c := planOption{spec: EA.NodeSpec{NodeType: "H100"}, price: 1.43, cold: 80, rate: 1, spendRate: 1.43, available: true, priced: true, free: true, posted: true}
	if n := s.extraNodes(c); n != 0 {
		t.Fatalf("default: %d extra nodes, want 0", n)
	}
	t.Setenv("LFC_APP_GROW", "fastest")
	if n := s.extraNodes(c); n != 3 {
		t.Fatalf("%d extra nodes, want 3", n)
	}
	s.budget = 1208
	if n := s.extraNodes(c); n != 0 {
		t.Fatalf("budget for one node: %d extra nodes, want 0", n)
	}
	s.budget, c.posted = 3439, false
	if n := s.extraNodes(c); n != 0 {
		t.Fatalf("not posted: %d extra nodes, want 0", n)
	}
	s.pendingN, s.grow_blk = 2, true
	if s.granted(); !s.grow_blk || s.pendingN != 1 {
		t.Fatal("one of two granted: still waiting")
	}
	if s.granted(); s.grow_blk || s.pendingN != 0 {
		t.Fatal("all granted: not waiting")
	}
	if s.granted(); s.grow_blk || s.pendingN != 0 {
		t.Fatal("a late grant must not go below zero")
	}
}

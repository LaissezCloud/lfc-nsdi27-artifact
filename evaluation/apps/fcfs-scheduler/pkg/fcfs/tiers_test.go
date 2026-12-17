package fcfs

import (
	"testing"

	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

func h100s(n int) []*shr.Node {
	out := []*shr.Node{}
	for i := 1; i <= n; i++ {
		out = append(out, &shr.Node{Name: "H100_000" + string(rune('0'+i)), Type: "H100", Price: 1.43, NUMA: i})
	}
	return out
}

func tiered(nodes []*shr.Node) *Scheduler {
	s := NewScheduler(nodes)
	s.PreemptionEnabled = true
	s.TierMode = true
	s.NonPreemptPriceFactor = 0.35
	return s
}

// Prices and preemption follow the tier each tenant chose; a tenant that has
// not chosen is on-demand.
func TestTierChoiceSetsPriceAndPriority(t *testing.T) {
	s := tiered(h100s(2))
	s.SetTier("ns_batch-app_1", TierSpot)
	if got := s.PriceForCaller("ns_batch-app_1", 1.43); got < 0.5004 || got > 0.5006 {
		t.Fatalf("spot price %v, want 0.5005", got)
	}
	if got := s.PriceForCaller("ns_train-app_1", 1.43); got != 1.43 {
		t.Fatalf("unchosen tenant billed %v, want list", got)
	}
	if !s.IsPreemptible("ns_batch-app_1") || s.IsPriority("ns_batch-app_1") {
		t.Fatal("spot tenant must be preemptible, not priority")
	}
	if !s.IsPriority("ns_train-app_1") || s.IsPreemptible("ns_train-app_1") {
		t.Fatal("on-demand tenant must be priority, not preemptible")
	}
}

// An on-demand request takes a node from a spot holder, never from another
// on-demand holder; the quote says how many nodes each tier could have now.
func TestOnDemandPreemptsOnlySpot(t *testing.T) {
	s := tiered(h100s(2))
	s.SetTier("ns_batch-app_1", TierSpot)
	s.SetTier("ns_train-app_1", TierOnDemand)
	s.SetTier("ns_train-app_2", TierOnDemand)
	if tr, _, _ := s.NewClaim(claim("ns_batch-app_1", "b1", "H100", 0.6), "H100", s.QType); len(tr) != 1 {
		t.Fatal("spot batch should get a free node")
	}
	if tr, _, _ := s.NewClaim(claim("ns_train-app_1", "t1", "H100", 1.5), "H100", s.QType); len(tr) != 1 {
		t.Fatal("on-demand train should get the other free node")
	}
	q := s.Quote("ns_train-app_2", "H100")
	if !q.Enabled || q.Free != 0 || q.SpotHeld != 1 || q.OnDemand != 1.43 {
		t.Fatalf("quote %+v", q)
	}
	tr, pre, err := s.NewClaim(claim("ns_train-app_2", "t2", "H100", 1.5), "H100", s.QType)
	if err != nil || len(tr) != 1 || len(pre) != 1 || pre[0].AppID != "ns_batch-app_1" {
		t.Fatalf("on-demand claim: fills %v preempted %v err %v", tr, pre, err)
	}
	// Both nodes are now on-demand: a further on-demand claim waits.
	tr, pre, _ = s.NewClaim(claim("ns_train-app_3", "t3", "H100", 1.5), "H100", s.QType)
	if len(tr) != 0 || len(pre) != 0 || len(s.QType["H100"]) != 1 {
		t.Fatalf("expected the claim to wait: fills %v preempted %v queue %v", tr, pre, s.QType["H100"])
	}
}

// A spot tenant that becomes on-demand moves ahead of spot claims in line and
// is served from spot holders at once.
func TestUpgradeReordersAndPreempts(t *testing.T) {
	s := tiered(h100s(1))
	s.SetTier("ns_batch-app_1", TierSpot)
	s.SetTier("ns_batch-app_2", TierSpot)
	s.SetTier("ns_train-app_1", TierSpot)
	s.NewClaim(claim("ns_batch-app_1", "b1", "H100", 0.6), "H100", s.QType)
	s.NewClaim(claim("ns_batch-app_2", "b2", "H100", 0.6), "H100", s.QType)
	t1 := claim("ns_train-app_1", "t1", "H100", 0.6)
	s.NewClaim(t1, "H100", s.QType)
	if q := s.QType["H100"]; len(q) != 2 || q[0].AppID != "ns_batch-app_2" {
		t.Fatalf("spot claims wait in arrival order: %v", q)
	}
	if !s.SetTier("ns_train-app_1", TierOnDemand) {
		t.Fatal("tier change not reported")
	}
	if q := s.QType["H100"]; q[0].AppID != "ns_train-app_1" {
		t.Fatalf("upgraded claim should lead the line: %v", q)
	}
	tr, pre, err := s.PreemptFor(t1)
	if err != nil || len(tr) != 1 || len(pre) != 1 || pre[0].AppID != "ns_batch-app_1" || t1.Remaining != 0 {
		t.Fatalf("upgrade: fills %v preempted %v err %v remaining %d", tr, pre, err, t1.Remaining)
	}
	if s.State["H100_0001"].Owner != "ns_train-app_1" {
		t.Fatal("node not handed to the upgraded tenant")
	}
}

// Without tier mode nothing changes: the static patterns decide.
func TestNoTierModeKeepsPatterns(t *testing.T) {
	s := NewScheduler(cluster())
	spot(s, "*train-app_*")
	if s.SetTier("a_train-app_1", TierOnDemand) {
		t.Fatal("SetTier must be ignored outside tier mode")
	}
	if !s.IsPreemptible("a_train-app_1") || s.Quote("a_train-app_1", "H100").Enabled {
		t.Fatal("pattern contract changed")
	}
}

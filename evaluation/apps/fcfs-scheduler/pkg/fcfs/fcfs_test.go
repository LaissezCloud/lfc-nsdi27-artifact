package fcfs

import (
	"testing"

	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

func cluster() []*shr.Node {
	return []*shr.Node{
		{Name: "H100_0001", Type: "H100", Price: 1.43},
		{Name: "H100_0002", Type: "H100", Price: 1.43, ScaleOut: 1},
		{Name: "A100_0001", Type: "A100", Price: 0.86},
	}
}

func claim(app, id, typ string, price float64) *shr.Claim {
	return &shr.Claim{AppID: app, TAID: app, ReqID: id, Type: typ, Locality: shr.ANYWHERE, Amount: 1, Remaining: 1, Price: price}
}

func spot(s *Scheduler, victims ...string) {
	s.PreemptionEnabled = true
	s.PriorityPatterns = []string{"*infer-app_*"}
	s.VictimPatterns = victims
	s.NonPreemptPriceFactor = 0.35
}

// Requests that cannot be served wait in arrival order; a freed node goes to
// the oldest waiting claim.
func TestWaitInArrivalOrder(t *testing.T) {
	s := NewScheduler(cluster())
	for i, app := range []string{"a_batch-app_1", "a_train-app_1", "a_batch-app_2", "a_train-app_2"} {
		tr, _, err := s.NewClaim(claim(app, app, "H100", 1.5), "H100", s.QType)
		if err != nil {
			t.Fatal(err)
		}
		if (i < 2) != (len(tr) == 1) {
			t.Fatalf("claim %d: fills %v", i, tr)
		}
	}
	if len(s.QType["H100"]) != 2 {
		t.Fatalf("queue %v", s.QType["H100"])
	}
	fills, err := s.Relinquish("H100_0001", "a_batch-app_1")
	if err != nil || len(fills) != 1 || fills[0].OrderID != "a_batch-app_2" {
		t.Fatalf("relinquish fills %v err %v, want a_batch-app_2", fills, err)
	}
	fills, _ = s.Relinquish("H100_0002", "a_train-app_1")
	if len(fills) != 1 || fills[0].OrderID != "a_train-app_2" {
		t.Fatalf("second relinquish fills %v, want a_train-app_2", fills)
	}
}

// Admission is at the price the caller is billed.
func TestAdmissionAtBilledPrice(t *testing.T) {
	s := NewScheduler(cluster())
	if s.Admits("a_train-app_1", 0.86, 0.85) || !s.Admits("a_train-app_1", 0.86, 0.86) {
		t.Fatal("FCFS must admit at list and refuse below it")
	}
	spot(s, "*train-app_*")
	if !s.Admits("a_train-app_1", 0.86, 0.31) {
		t.Fatal("FCFS-P preemptible train must be admitted at the spot price 0.301")
	}
	if s.Admits("a_train-app_1", 0.86, 0.29) {
		t.Fatal("below the spot price must be refused")
	}
	if s.Admits("a_batch-app_1", 1.43, 1.0) || s.Admits("a_infer-app_1", 1.43, 1.0) {
		t.Fatal("batch (not preemptible) and infer (priority) pay list")
	}
	if p := s.PriceForCaller("a_batch-app_1", 1.43); p != 1.43 {
		t.Fatalf("batch billed %v, want list", p)
	}
	if p := s.PriceForCaller("a_train-app_1", 1.0); p != 0.35 {
		t.Fatalf("train billed %v, want 0.35", p)
	}
}

// Without victim lines every non-priority tenant is preemptible.
func TestVictimDefaultIsAllNonPriority(t *testing.T) {
	s := NewScheduler(cluster())
	spot(s)
	if !s.IsPreemptible("a_batch-app_1") || s.IsPreemptible("a_infer-app_1") {
		t.Fatal("default victim set")
	}
}

// Only the classes the contract names are preempted.
func TestPreemptOnlyNamedClasses(t *testing.T) {
	s := NewScheduler(cluster())
	spot(s, "*train-app_*")
	s.NewClaim(claim("a_batch-app_1", "b1", "H100", 1.5), "H100", s.QType)
	s.NewClaim(claim("a_train-app_1", "t1", "H100", 0.6), "H100", s.QType)
	tr, pre, err := s.NewClaim(claim("a_infer-app_1", "i1", "H100", 2), "H100", s.QType)
	if err != nil || len(tr) != 1 || len(pre) != 1 || pre[0].AppID != "a_train-app_1" {
		t.Fatalf("fills %v preempted %v err %v; want train preempted only", tr, pre, err)
	}
	tr, pre, _ = s.NewClaim(claim("a_infer-app_1", "i2", "H100", 2), "H100", s.QType)
	if len(tr) != 0 || len(pre) != 0 || len(s.QType["H100"]) != 1 {
		t.Fatalf("batch must not be preempted: fills %v preempted %v queue %v", tr, pre, s.QType["H100"])
	}
}

// The book shows only real orders: an ask only for a free node, bids only
// from waiting claims, and the caller's posted price as rent.
func TestBookHasNoPhantomBuyer(t *testing.T) {
	s := NewScheduler(cluster())
	d, ok := s.NodeDepth("a_batch-app_1", "A100_0001")
	if !ok || len(d.Bid) != 0 || len(d.Ask) != 1 || d.Rent != "0.860000" {
		t.Fatalf("idle node book %+v", d)
	}
	s.NewClaim(claim("a_batch-app_1", "b1", "A100", 1.0), "A100", s.QType)
	d, _ = s.NodeDepth("a_batch-app_1", "A100_0001")
	if len(d.Bid) != 0 || len(d.Ask) != 0 {
		t.Fatalf("held node with nobody waiting must show no bid and no ask: %+v", d)
	}
	s.NewClaim(claim("a_train-app_1", "t1", "A100", 0.9), "A100", s.QType)
	d, _ = s.NodeDepth("a_batch-app_1", "A100_0001")
	if d.Bid["0.900000"] != "1" || len(d.Bid) != 1 {
		t.Fatalf("waiting claim must appear at its limit: %+v", d)
	}
	sd := s.SetDepth("a_x_1", s.Cluster.ByType["H100"], s.QType["H100"])
	if sd.Ask["1.430000"] != "2" || len(sd.Bid) != 0 {
		t.Fatalf("type book %+v", sd)
	}
	spot(s, "*train-app_*")
	d, _ = s.NodeDepth("a_train-app_9", "H100_0001")
	if d.Rent != "0.500500" {
		t.Fatalf("preemptible caller rent %q, want spot", d.Rent)
	}
}

func TestRemoveClaim(t *testing.T) {
	s := NewScheduler(cluster())
	c1, c2 := claim("a", "1", "A100", 1), claim("b", "2", "A100", 1)
	s.NewClaim(claim("z", "0", "A100", 1), "A100", s.QType)
	s.NewClaim(c1, "A100", s.QType)
	s.NewClaim(c2, "A100", s.QType)
	if !RemoveClaim(s.QType, "A100", c1) || len(s.QType["A100"]) != 1 || s.QType["A100"][0] != c2 {
		t.Fatalf("queue after remove %v", s.QType["A100"])
	}
}

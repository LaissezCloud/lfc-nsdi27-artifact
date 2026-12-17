package fsms

import (
	"context"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// A node that fills after Done/TimedOut is
// released once from the finished state (a failed request is retried); nodes already asked are not asked
// again while their release is in flight.
func TestFinishedTenantReleasesLateNodeOnce(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{})
	nodes := map[string]NodeInfo{"H100_0001": {}}
	var d drainSet
	// a first request that fails (market unreachable) is not recorded, so
	// the next call asks again
	down, downAPI := newFakeMarket(t, map[string]EA.OrderBook{})
	down.srv.Close()
	d.shrinkAll(context.Background(), downAPI, nodes, "test", false)
	if _, asked := d.asked["H100_0001"]; asked || d.failed["H100_0001"] != 1 {
		t.Fatalf("failed request recorded as asked: %+v", d)
	}
	d.shrinkAll(context.Background(), api, nodes, "test", true) // Done
	if len(m.shrink) != 1 || m.shrink[0] != "H100_0001" {
		t.Fatalf("Done: want H100_0001 released, got %v", m.shrink)
	}
	d.shrinkAll(context.Background(), api, nodes, "test", false) // Finished, release in flight
	if len(m.shrink) != 1 {
		t.Fatalf("a node already asked was asked again: %v", m.shrink)
	}
	nodes["A100_0002"] = NodeInfo{} // fills after Done
	for i := 0; i < 3; i++ {
		d.shrinkAll(context.Background(), api, nodes, "test", false)
	}
	if len(m.shrink) != 2 || m.shrink[1] != "A100_0002" {
		t.Fatalf("late node: want A100_0002 released once, got %v", m.shrink)
	}
}

package fsms

import (
	"context"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// A move does not take back a type at or above the price it was given up at
// while the tenant is ahead.
func TestTrainMoveRespectsPause(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{
		"H100|Anywhere|": ask(0.9),
		"A100|Anywhere|": ask(0.5),
		"A100_0001||":    rent(0.5),
	})
	s := newTrainForTest()
	s.eaapi = api
	s.cluster.nodes = map[string]NodeInfo{"A100_0001": {}}
	s.deployedNodes = map[string]struct{}{"A100_0001": {}}
	work := s.runRemainingWork()
	s.maxTicks = int(3 * work / 0.45)
	s.paused.note("H100", 0.8) // gave an H100 up at rent 0.8 while ahead
	t.Logf("urgency %.3f work %.0f maxTicks %d", s.Urgency(), work, s.maxTicks)
	if !s.paused.blocks("H100", 0.9, s.Urgency()) {
		t.Skip("pause not active in this setup")
	}
	s.considerMove(context.Background())
	for _, g := range m.grows {
		if g.NodeType == "H100" {
			t.Fatalf("considerMove bought H100 at 0.9 back while the pause memo bars it (grows %+v, swapFrom %q)", m.grows, s.swapFrom)
		}
	}
	t.Logf("grows %+v", m.grows)
}

// The same for the probe of a consolidation.
func TestTrainConsolidationRespectsPause(t *testing.T) {
	for _, maxTicks := range []int{262, 300, 400, 600, 1000} {
		m, s := consolidationSetup(t, true, maxTicks, map[string]EA.OrderBook{"H100|SameSocket|H100_0007": ask(0.5)})
		u := s.Urgency()
		s.considerConsolidation(context.Background())
		probed := s.consolStage == 1 && len(m.grows) > 0
		t.Logf("maxTicks %d urgency %.3f probed %v", maxTicks, u, probed)
		if !probed || u >= 1 {
			continue
		}
		m, s = consolidationSetup(t, true, maxTicks, map[string]EA.OrderBook{"H100|SameSocket|H100_0007": ask(0.5)})
		s.paused.note("H100", 0.25) // gave an H100 up at rent 0.25 while ahead
		s.considerConsolidation(context.Background())
		if s.consolStage != 0 || len(m.grows) != 0 {
			t.Fatalf("consolidation probed H100 while the pause memo bars it (grows %+v)", m.grows)
		}
		return
	}
	t.Skip("no ahead setup in which consolidation probes")
}

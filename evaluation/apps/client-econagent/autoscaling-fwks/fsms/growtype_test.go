package fsms

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"go.opentelemetry.io/otel"
)

// fakeMarket stands in for the tenant's EA (/grow, /shrink) and the books
// readBook returns. Books are keyed "type|locality|relTo" (exact node: "name||").
type fakeMarket struct {
	mu     sync.Mutex
	books  map[string]EA.OrderBook
	grows  []GrowRequestItem
	shrink []string
	srv    *httptest.Server
	old    func(context.Context, *EAClient, string, string, string) (EA.OrderBook, error)
}

func newFakeMarket(t *testing.T, books map[string]EA.OrderBook) (*fakeMarket, *EAClient) {
	EA.Tracer = otel.Tracer("growtype-test")
	m := &fakeMarket{books: books, old: readBook}
	m.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		switch r.URL.Path {
		case "/grow":
			var items []GrowRequestItem
			_ = json.NewDecoder(r.Body).Decode(&items)
			m.grows = append(m.grows, items...)
		case "/shrink":
			var items []ShrinkRequestItem
			_ = json.NewDecoder(r.Body).Decode(&items)
			for _, it := range items {
				m.shrink = append(m.shrink, it.NodeType)
			}
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	readBook = func(_ context.Context, _ *EAClient, nodeType, locality, relTo string) (EA.OrderBook, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		b, ok := m.books[nodeType+"|"+locality+"|"+relTo]
		if !ok {
			return EA.OrderBook{}, fmt.Errorf("no book %s|%s|%s", nodeType, locality, relTo)
		}
		return b, nil
	}
	t.Cleanup(func() { readBook = m.old; m.srv.Close() })
	c := NewEAClient(m.srv.URL)
	c.PASSTHROUGH_BaseURL = m.srv.URL
	return m, c
}

func ask(p float64) EA.OrderBook  { return EA.OrderBook{BestAsk: p, Rent: p} }
func rent(p float64) EA.OrderBook { return EA.OrderBook{BestBid: p, Rent: p} }



func newBatchForTest() *BatchSLOSimulator {
	unsetAll("BATCH_APP_BUDGET", "BATCH_APP_DEADLINE", "BATCH_APP_WORK_TOTAL", "BATCH_APP_SLO_PENALTY",
		"BATCH_SLO_MISS_PENALTY_COEFF", "BATCH_APP_MAX_NODES")
	s := NewBatchSLOSimulator(1, true)
	s.work2do = s.work2dof
	return s
}






func TestAcquireAndHoldPrice(t *testing.T) {
	near(t, "free node", acquirePrice(EA.OrderBook{BestAsk: 0.5, BestBid: 2.0, Rent: 2.0}), 0.5)
	near(t, "all held, lfc", acquirePrice(EA.OrderBook{BestBid: 2.0, Rent: 2.0}), 2.0)
	near(t, "all held, posted", acquirePrice(EA.OrderBook{BestBid: 1.9, Rent: 1.43}), 1.43)
	near(t, "hold posted", holdPrice(EA.OrderBook{BestBid: 1.9, Rent: 1.43}), 1.43)
	if !math.IsInf(costPerProgress(1, 0), 1) || !math.IsNaN(costPerProgress(0, 1)) {
		t.Fatal("costPerProgress edge cases")
	}
}


// Train: an H100 request that expires unfilled is followed by an A100 request.
func TestTrainTriesOtherTypeAfterUnfilledGrow(t *testing.T) {
	// no node held: only H100 can reach 800 work by tick 750 (A100: 0.45/tick)
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(1.0), "A100|Anywhere|": ask(0.6)})
	s := newTrainForTest()
	s.eaapi = api
	s.planGrowth(context.Background())
	if len(m.grows) != 1 || m.grows[0].NodeType != "H100" {
		t.Fatalf("first pick: want H100, got %+v", m.grows)
	}
	s.Tick = 50
	s.grow_blk = 0 // what the 40-tick expiry does
	s.avoidLastGrow()
	s.planGrowth(context.Background())
	if len(m.grows) != 2 || m.grows[1].NodeType != "A100" {
		t.Fatalf("after expiry: want A100, got %+v", m.grows)
	}
}

// A waiting request is kept at the timeout (queue place). Train
// then adds one request for a type with nothing waiting, and none for the
// waiting type; with a kept request and no other useful type it adds nothing.
func TestTrainKeepsWaitingRequestAndAsksForAnotherType(t *testing.T) {
	m, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": ask(1.0), "A100|Anywhere|": ask(0.6)})
	s := newTrainForTest()
	s.eaapi = api
	s.planGrowth(context.Background()) // H100 requested
	if len(m.grows) != 1 || m.grows[0].NodeType != "H100" {
		t.Fatalf("first pick: want H100, got %+v", m.grows)
	}
	// timeout: the H100 request is still waiting and kept
	s.Tick = 50
	s.keptWaiting = map[string]int{"H100": 1}
	if !s.planGrowth(context.Background()) {
		t.Fatal("a request is pending")
	}
	if len(m.grows) != 2 || m.grows[1].NodeType != "A100" {
		t.Fatalf("kept H100 waiting: want an added A100 request, got %+v", m.grows)
	}
	if s.grow_blk != 2 {
		t.Fatalf("grow_blk %d, want 2 (kept + added)", s.grow_blk)
	}
	// at the cap with two pending: nothing more
	s.keptWaiting = map[string]int{"H100": 1, "A100": 1}
	s.planGrowth(context.Background())
	if len(m.grows) != 2 {
		t.Fatalf("at the cap: no further request, got %+v", m.grows)
	}
}

// Infer asks only for the profiled types the cluster has.
func TestInferRequestsOnlyTypesPresent(t *testing.T) {
	_, api := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": {BestAsk: 0.5}})
	if got := presentGrowTypes(context.Background(), api); len(got) != 1 || got[0] != "H100" {
		t.Fatalf("H100-only cluster: want [H100], got %v", got)
	}
	_, api2 := newFakeMarket(t, map[string]EA.OrderBook{"H100|Anywhere|": {BestAsk: 0.5}, "A100|Anywhere|": {BestAsk: 0.3}})
	if got := presentGrowTypes(context.Background(), api2); len(got) != 2 || got[0] != "A100" || got[1] != "H100" {
		t.Fatalf("both types: want [A100 H100], got %v", got)
	}
	_, api3 := newFakeMarket(t, map[string]EA.OrderBook{})
	if got := presentGrowTypes(context.Background(), api3); len(got) != len(inferGrowOrder()) {
		t.Fatalf("nothing checkable: want the full order, got %v", got)
	}
}

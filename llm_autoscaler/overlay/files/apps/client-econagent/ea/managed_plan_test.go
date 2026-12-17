package ea

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
)

func TestApplyMarketPlanIsIdempotent(t *testing.T) {
	var buys atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			fmt.Fprint(w, "{}")
			return
		}
		if r.Method == http.MethodPost {
			buys.Add(1)
			fmt.Fprint(w, `["bid-1"]`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	e := &EA{opts: Options{ServerName: strings.TrimPrefix(server.URL, "http://")}, cli: server.Client(), state: persisted{TradingAccID: "acc"}, Holdings: map[string]HeldNode{}, orderDetail: map[string]OrderInfo{}, appliedPlans: map[string]uint64{}}
	plan := llmautoscaler.MarketPlan{DecisionID: "decision-1", SnapshotSequence: 1, DesiredBids: []llmautoscaler.DesiredBid{{Selector: llmautoscaler.ResourceSelector{Type: "H100", Topology: map[string]string{"locality": "Anywhere"}}, Count: 1, UnitPrice: 2, Currency: "credits"}}, SellNodeIDs: []string{}, Rationale: "test", Diagnostics: map[string]float64{}}
	if err := e.ApplyMarketPlan(context.Background(), plan); err != nil {
		t.Fatal(err)
	}
	if err := e.ApplyMarketPlan(context.Background(), plan); err != nil {
		t.Fatal(err)
	}
	if got := buys.Load(); got != 1 {
		t.Fatalf("submitted %d buys, want 1", got)
	}
	plan.SnapshotSequence = 2
	if err := e.ApplyMarketPlan(context.Background(), plan); err == nil {
		t.Fatal("reused decision ID for a new snapshot was accepted")
	}
}

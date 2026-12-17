package fsms

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The tier rule gives the choices a tenant would make: batches spot and trains
// on-demand, or batches on-demand before the train arrives and the train spot.
func TestChooseTierKnownChoices(t *testing.T) {
	trainRate := func(n int) float64 { return float64(n) * 1.0 * dataParallelEfficiency(n) }
	cases := []struct {
		name                   string
		q                      tierQuote
		work, left, cold, rate float64
		want                   string
	}{
		// U1, tick 0: 600 work, deadline 2000, one H100 (rate 1) or A100 (0.6), nodes free.
		{"u1 batch H100", tierQuote{Free: 6}, 600, 2000, 80, 1.0, tierSpot},
		{"u1 batch A100", tierQuote{Free: 2}, 600, 2000, 80, 0.6, tierSpot},
		// U1, tick 100: 400 work in 360 ticks on 2 H100; every H100 held by a spot batch.
		{"u1 train", tierQuote{Free: 0, SpotHeld: 4}, 400, 360, 25, trainRate(2), tierOnDemand},
		// U2, tick 0: 400 work, deadline 600 on one H100: just affords one preemption.
		{"u2 batch at 0", tierQuote{Free: 4}, 400, 600, 80, 1.0, tierSpot},
		// U2, tick 100: 800 work, horizon 900, 4 H100; all held on-demand: waits, as spot.
		{"u2 train", tierQuote{Free: 0, SpotHeld: 0}, 800, 900, 25, trainRate(4), tierSpot},
		// A tenant that must wait and could not afford a preemption waits on-demand.
		{"wait, no slack", tierQuote{}, 400, 250, 25, trainRate(2), tierOnDemand},
		// Free node but no slack for a preemption: on-demand.
		{"free, no slack", tierQuote{Free: 1}, 400, 550, 80, 1.0, tierOnDemand},
	}
	for _, c := range cases {
		if got := chooseTier(c.q, c.work, c.left, c.cold, c.rate); got != c.want {
			t.Errorf("%s: got %s, want %s", c.name, got, c.want)
		}
	}
	// U2 batch: spot at tick 0, on-demand from tick 41 (before the train at 100).
	if mustUpgrade(tierSpot, 400, 560, 80, 1.0) {
		t.Error("u2 batch at tick 40 still affords a preemption")
	}
	if !mustUpgrade(tierSpot, 400, 559, 80, 1.0) {
		t.Error("u2 batch at tick 41 must become on-demand")
	}
	if mustUpgrade(tierOnDemand, 400, 10, 80, 1.0) {
		t.Error("on-demand never changes")
	}
}

// Against a market without tiers (404) the tenant asks once and never again.
func TestTierPolicyOffWithoutTiers(t *testing.T) {
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.NotFound(w, r)
	}))
	defer srv.Close()
	api := &EAClient{PASSTHROUGH_BaseURL: srv.URL, HTTP: srv.Client()}
	var p tierPolicy
	p.beforeGrow(context.Background(), api, "t", 0, "H100", 100, 1000, 25, 1)
	p.beforeGrow(context.Background(), api, "t", 1, "H100", 100, 1000, 25, 1)
	p.check(context.Background(), api, "t", 2, "", 100, 10, 25, 1)
	if calls != 1 || p.chosen() != "" {
		t.Fatalf("calls %d tier %q, want 1 call and no tier", calls, p.chosen())
	}
}

// With tiers the tenant posts its choice, then upgrades once when urgent.
func TestTierPolicyChoosesAndUpgrades(t *testing.T) {
	var posted []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]string
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["tier"] != "" {
			posted = append(posted, req["tier"])
		}
		_ = json.NewEncoder(w).Encode(tierQuote{Enabled: true, Free: 2})
	}))
	defer srv.Close()
	api := &EAClient{PASSTHROUGH_BaseURL: srv.URL, HTTP: srv.Client()}
	var p tierPolicy
	p.beforeGrow(context.Background(), api, "b", 0, "H100", 600, 2000, 80, 1)
	if p.chosen() != tierSpot {
		t.Fatalf("chose %q, want spot", p.chosen())
	}
	p.check(context.Background(), api, "b", 10, "", 600, 1990, 80, 1)  // still slack
	p.check(context.Background(), api, "b", 1300, "", 600, 700, 80, 1) // no slack
	p.check(context.Background(), api, "b", 1301, "", 600, 699, 80, 1)
	if p.chosen() != tierOnDemand || len(posted) != 2 || posted[0] != tierSpot || posted[1] != tierOnDemand {
		t.Fatalf("tier %q posted %v", p.chosen(), posted)
	}
}

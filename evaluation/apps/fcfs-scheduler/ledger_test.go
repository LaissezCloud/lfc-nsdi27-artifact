package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A trade is logged twice from one map ("order_matched", then "trade"). Each
// event must be encoded before the call returns, or the second call changes
// the map while the first is being encoded.
func TestLedgerEventEncodesBeforeReturning(t *testing.T) {
	const n = 300
	kinds := make(chan string, 2*n)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e map[string]any
		_ = json.NewDecoder(r.Body).Decode(&e)
		k, _ := e["kind"].(string)
		kinds <- k
	}))
	defer srv.Close()
	t.Setenv("LC_DASHBOARD_URL", srv.URL)
	for i := 0; i < n; i++ {
		fields := map[string]any{"order_id": i, "price": 1.0, "instrument": "H100_0001"}
		ledgerEvent("order_matched", fields)
		ledgerEvent("trade", fields)
		if i%20 == 0 {
			time.Sleep(5 * time.Millisecond)
		}
	}
	got := map[string]int{}
	for i := 0; i < 2*n; i++ {
		select {
		case k := <-kinds:
			got[k]++
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d events arrived: %v", i, 2*n, got)
		}
	}
	if got["order_matched"] != n || got["trade"] != n {
		t.Fatalf("events by kind: %v, want %d of each", got, n)
	}
}

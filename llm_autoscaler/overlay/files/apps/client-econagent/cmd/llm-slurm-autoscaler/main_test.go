package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
)

func TestPreflightCoversAllProfiles(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		call := calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if call%2 == 1 {
			fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"read","type":"function","function":{"name":"get_budget","arguments":"{}"}}]}}]}`)
			return
		}
		sequence := (call + 1) / 2
		fmt.Fprintf(w, `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"final","type":"function","function":{"name":"submit_market_plan","arguments":"{\"decision_id\":\"preflight-%d\",\"snapshot_sequence\":%d,\"desired_bids\":[],\"sell_node_ids\":[],\"rationale\":\"hold\",\"diagnostics\":{}}"}}]}}]}`, sequence, sequence)
	}))
	defer server.Close()
	client := llmautoscaler.NewClient(llmautoscaler.ClientConfig{Endpoint: server.URL, Model: "fake"})
	if err := runPreflight(context.Background(), client, 0); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 6 {
		t.Fatalf("got %d calls, want 6", calls.Load())
	}
}

package llmautoscaler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestClientBoundedToolLoop(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"get_budget","arguments":"{}"}}]}}],"usage":{"prompt_tokens":10,"completion_tokens":2}}`)
			return
		}
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"c2","type":"function","function":{"name":"submit_market_plan","arguments":"{\"decision_id\":\"d\",\"snapshot_sequence\":7,\"desired_bids\":[],\"sell_node_ids\":[],\"rationale\":\"hold\",\"diagnostics\":{}}"}}]}}],"usage":{"prompt_tokens":12,"completion_tokens":4}}`)
	}))
	defer server.Close()
	snapshot, _ := validFixture()
	record, err := NewClient(ClientConfig{Endpoint: server.URL, Model: "test", MaxToolRounds: 3}).Decide(context.Background(), snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if record.Plan.DecisionID != "d" || record.ToolCalls != 2 || record.PromptTokens != 22 {
		t.Fatalf("unexpected record: %+v", record)
	}
}

func TestClientRejectsUnknownTool(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"choices":[{"message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"run_shell","arguments":"{}"}}]}}]}`)
	}))
	defer server.Close()
	snapshot, _ := validFixture()
	if _, err := NewClient(ClientConfig{Endpoint: server.URL, Model: "test"}).Decide(context.Background(), snapshot); err == nil {
		t.Fatal("unknown tool accepted")
	}
}

func TestDecodePlanRejectsUnconstrainedOutput(t *testing.T) {
	var plan MarketPlan
	if err := decodePlan(`{"decision_id":"d","snapshot_sequence":1,"desired_bids":[],"sell_node_ids":[],"rationale":"hold","diagnostics":{},"shell":"rm"}`, &plan); err == nil {
		t.Fatal("unknown field was accepted")
	}
	if err := decodePlan(`{"decision_id":"d"} {}`, &plan); err == nil {
		t.Fatal("trailing JSON was accepted")
	}
}

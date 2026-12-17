package llmautoscaler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
)

type scriptedModel struct {
	tool, args string
	err        error
	calls      atomic.Int32
	lastTools  []map[string]any
	requests   []completionRequest
	lastMsgs   []chatMessage
}

func (m *scriptedModel) completeWith(_ context.Context, r completionRequest) (chatResponse, error) {
	msgs, tools := r.Messages, r.Tools
	m.requests = append(m.requests, r)
	m.calls.Add(1)
	m.lastTools, m.lastMsgs = tools, msgs
	if m.err != nil {
		return chatResponse{}, m.err
	}
	var resp chatResponse
	call := toolCall{ID: "c", Type: "function"}
	call.Function.Name, call.Function.Arguments = m.tool, m.args
	resp.Choices = make([]struct {
		Message      chatMessage `json:"message"`
		FinishReason string      `json:"finish_reason,omitempty"`
	}, 1)
	resp.Choices[0].Message = chatMessage{Role: "assistant", ToolCalls: []toolCall{call}}
	return resp, nil
}

type countingPoster struct{ plans []MarketPlan }

func (p *countingPoster) PostPlan(_ context.Context, plan MarketPlan) (PlanResponse, error) {
	p.plans = append(p.plans, plan)
	return PlanResponse{Status: PlanApplied, DecisionID: plan.DecisionID, LiveSequence: plan.SnapshotSequence}, nil
}

func planArgs(t *testing.T, price float64, count int) string {
	t.Helper()
	_, plan := validFixture()
	plan.DesiredBids[0].UnitPrice, plan.DesiredBids[0].Count = price, count
	raw, _ := json.Marshal(plan)
	return string(raw)
}

func TestAgentDecisionOutcomes(t *testing.T) {
	tests := []struct {
		name         string
		model        *scriptedModel
		planRequired bool
		wantOutcome  PlanStatus
		wantPosts    int
		wantHold     bool
	}{
		{"hold posts nothing", &scriptedModel{tool: "hold", args: `{"reason":"on track"}`}, false, PlanHeld, 0, true},
		{"model error holds", &scriptedModel{err: errors.New("down")}, false, PlanHeld, 0, true},
		{"invalid plan is not posted", &scriptedModel{tool: "submit_market_plan", args: planArgs(t, 99, 1)}, false, PlanInvalid, 0, true},
		{"malformed arguments", &scriptedModel{tool: "submit_market_plan", args: `{"decision_id":`}, false, PlanInvalid, 0, true},
		{"valid plan posted once", &scriptedModel{tool: "submit_market_plan", args: planArgs(t, 3, 1)}, false, PlanApplied, 1, true},
		{"hold refused when plan required", &scriptedModel{tool: "hold", args: `{"reason":"x"}`}, true, PlanInvalid, 0, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			frame := frameFixture()
			frame.PlanAckPending = tt.planRequired
			store := NewTelemetryStore(8)
			w := store.Add(time.Now(), frame)
			poster := &countingPoster{}
			var logBuf bytes.Buffer
			agent := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch", Log: &logBuf}, store, tt.model, poster)
			rec := agent.DecideOnce(context.Background(), w)
			if rec.Outcome != tt.wantOutcome || len(poster.plans) != tt.wantPosts {
				t.Fatalf("outcome=%s detail=%q posts=%d", rec.Outcome, rec.Detail, len(poster.plans))
			}
			offersHold := false
			for _, tool := range tt.model.lastTools {
				if tool["function"].(map[string]any)["name"] == "hold" {
					offersHold = true
				}
			}
			if offersHold != tt.wantHold {
				t.Fatalf("hold offered=%v want %v", offersHold, tt.wantHold)
			}
			var logged DecisionLog
			if err := json.Unmarshal(logBuf.Bytes(), &logged); err != nil || logged.Outcome != tt.wantOutcome {
				t.Fatalf("decision log %q: %v", logBuf.String(), err)
			}
			if tt.wantPosts == 1 && (poster.plans[0].SnapshotSequence != frame.Snapshot.Sequence || !strings.HasPrefix(poster.plans[0].DecisionID, frame.App)) {
				t.Fatalf("agent did not own plan identity: %+v", poster.plans[0])
			}
		})
	}
}

func TestSessionFeedsBackOutcomesAndStaysBounded(t *testing.T) {
	frame := frameFixture()
	store := NewTelemetryStore(64)
	model := &scriptedModel{tool: "submit_market_plan", args: planArgs(t, 99, 1)}
	agent := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch", WindowHistory: 4, DecisionHistory: 2, MaxPromptChars: 12000}, store, model, &countingPoster{})
	for i := 0; i < 20; i++ {
		agent.DecideOnce(context.Background(), store.Add(time.Now(), frame))
	}
	joined := ""
	tools, windows := 0, 0
	for _, m := range model.lastMsgs {
		if s, ok := m.Content.(string); ok {
			joined += s
		}
		if m.Role == "tool" {
			tools++
		}
	}
	windows = strings.Count(joined, `"snapshot_sequence":7,"tick"`)
	if tools != 2 || !strings.Contains(joined, "pre-validation") {
		t.Fatalf("tool outcomes=%d, rejection reason fed back=%v", tools, strings.Contains(joined, "pre-validation"))
	}
	if windows > 4 || promptChars(model.lastMsgs) > 12000 {
		t.Fatalf("context not bounded: windows=%d chars=%d", windows, promptChars(model.lastMsgs))
	}
}

func TestOTLPReceiverDecodesRealExporter(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := NewTelemetryStore(8)
	go func() { _ = serveOTLPListener(ctx, lis, &OTLPReceiver{App: "ns_llm-batch-app_1", Store: store}) }()

	exporter, err := otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpoint(lis.Addr().String()), otlpmetricgrpc.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}
	reader := sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(time.Hour))
	res := resource.NewSchemaless(attribute.String(ResourceApp, "ns_llm-batch-app_1"), attribute.String(ResourceProfile, "batch"))
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader), sdkmetric.WithResource(res))
	meter := provider.Meter("test")
	want := frameFixture()
	points := EncodeTelemetryFrame(want)
	gauges := map[string]metric.Float64ObservableGauge{}
	var observables []metric.Observable
	for _, name := range TelemetryMetricNames {
		g, _ := meter.Float64ObservableGauge(name)
		gauges[name] = g
		observables = append(observables, g)
	}
	unrelated, _ := meter.Float64Counter("work_done")
	unrelated.Add(ctx, 1)
	if _, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		for _, p := range points {
			var kvs []attribute.KeyValue
			for k, v := range p.Attrs {
				kvs = append(kvs, attribute.String(k, v))
			}
			o.ObserveFloat64(gauges[p.Name], p.Value, metric.WithAttributes(kvs...))
		}
		return nil
	}, observables...); err != nil {
		t.Fatal(err)
	}
	if err := provider.ForceFlush(ctx); err != nil {
		t.Fatal(err)
	}
	got, ok := store.Latest()
	if !ok {
		t.Fatal("no window received")
	}
	got.Frame.Snapshot.ObservedAt = want.Snapshot.ObservedAt
	if fmt.Sprintf("%+v", got.Frame) != fmt.Sprintf("%+v", want) {
		t.Fatalf("decoded frame mismatch\n got: %+v\nwant: %+v", got.Frame, want)
	}
}

func TestPreflightScenariosAcceptValidDecisions(t *testing.T) {
	for _, profile := range []string{"batch", "infer", "train"} {
		scenarios := PreflightScenarios(profile)
		if len(scenarios) == 0 {
			t.Fatalf("%s has no scenarios", profile)
		}
		empty := `{"decision_id":"x","snapshot_sequence":3,"desired_bids":[],"sell_node_ids":[],"rationale":"keep","diagnostics":{}}`
		for name, frame := range scenarios {
			if err := ValidatePlan(frame.Snapshot, MarketPlan{DecisionID: "x", SnapshotSequence: 3, DesiredBids: []DesiredBid{}, SellNodeIDs: []string{}, Rationale: "keep", Diagnostics: map[string]float64{}}, frame.Validation()); err != nil && frame.Snapshot.MinNodes == 0 {
				t.Fatalf("%s/%s: empty plan invalid: %v", profile, name, err)
			}
		}
		model := &scriptedModel{tool: "submit_market_plan", args: empty}
		if profile == "infer" {
			model.tool, model.args = "hold", `{"reason":"ok"}`
		}
		if err := RunAgentPreflight(context.Background(), AgentConfig{Profile: profile}, model); err != nil {
			t.Fatalf("%s: %v", profile, err)
		}
	}
	if err := RunAgentPreflight(context.Background(), AgentConfig{Profile: "train"}, &scriptedModel{tool: "hold", args: `{"reason":"x"}`}); err == nil {
		t.Fatal("train preflight accepted hold while a plan was required")
	}
}

func TestAgentSkipsWindowsThatPredateAppliedPlan(t *testing.T) {
	frame := frameFixture()
	store := NewTelemetryStore(8)
	model := &scriptedModel{tool: "submit_market_plan", args: planArgs(t, 3, 1)}
	poster := &countingPoster{}
	agent := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch", IdleExit: time.Minute}, store, model, poster)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = agent.Run(ctx); close(done) }()
	waitFor := func(cond func() bool) {
		deadline := time.Now().Add(3 * time.Second)
		for !cond() && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
	}
	store.Add(time.Now(), frame) // decided and applied at sequence 7
	waitFor(func() bool { return model.calls.Load() == 1 })
	store.Add(time.Now(), frame) // still sequence 7: predates the plan
	time.Sleep(1500 * time.Millisecond)
	if model.calls.Load() != 1 {
		t.Fatalf("decided on a stale window: calls=%d", model.calls.Load())
	}
	next := frameFixture()
	next.Snapshot.Sequence = 8
	store.Add(time.Now(), next)
	waitFor(func() bool { return model.calls.Load() == 2 })
	cancel()
	<-done
	if model.calls.Load() != 2 {
		t.Fatalf("did not decide on the fresh window: calls=%d", model.calls.Load())
	}
}

func TestAgentMergesRepeatedBidsBeforeValidation(t *testing.T) {
	frame := frameFixture()
	frame.Snapshot.MaxNodes = 8
	frame.Snapshot.Budget.MaxAdditionalCommitment = 100
	frame.Snapshot.Budget.MaxSpendRate = 100
	_, plan := validFixture()
	plan.DesiredBids = append(plan.DesiredBids, plan.DesiredBids[0])
	raw, _ := json.Marshal(plan)
	store := NewTelemetryStore(4)
	poster := &countingPoster{}
	rec := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch"}, store, &scriptedModel{tool: "submit_market_plan", args: string(raw)}, poster).
		DecideOnce(context.Background(), store.Add(time.Now(), frame))
	if rec.Outcome != PlanApplied || len(poster.plans) != 1 || len(poster.plans[0].DesiredBids) != 1 || poster.plans[0].DesiredBids[0].Count != 2 {
		t.Fatalf("outcome=%s detail=%q plans=%+v", rec.Outcome, rec.Detail, poster.plans)
	}
	d := NewWindowDigest(Window{Frame: TelemetryFrame{Profile: "batch", OpenBids: []OpenBid{{OrderID: "a", NodeType: "A100", Price: 2}, {OrderID: "b", NodeType: "A100", Price: 2}}}})
	if len(d.OpenBids) != 1 || d.OpenBids[0].Count != 2 {
		t.Fatalf("open bids not grouped: %+v", d.OpenBids)
	}
}

func TestPreflightAllowsOneCorrectedAttempt(t *testing.T) {
	train := NewWindowDigest(Window{Frame: PreflightScenarios("train")["plan_required"]})
	if train.Derived["max_total_new_nodes"] != 3 {
		t.Fatalf("max_total_new_nodes: got %+v", train.Derived)
	}
	flaky := &flakyModel{first: `{"decision_id":"x","snapshot_sequence":3,"desired_bids":[{"selector":{"type":"H100","topology":{"locality":"Anywhere"}},"count":126,"unit_price":13,"currency":"credits"}],"sell_node_ids":[],"rationale":"too many","diagnostics":{}}`,
		then: `{"decision_id":"x","snapshot_sequence":3,"desired_bids":[{"selector":{"type":"H100","topology":{"locality":"Anywhere"}},"count":3,"unit_price":13,"currency":"credits"}],"sell_node_ids":[],"rationale":"close gap","diagnostics":{}}`}
	if err := RunAgentPreflight(context.Background(), AgentConfig{Profile: "infer"}, flaky); err != nil {
		t.Fatalf("one corrected attempt should pass: %v", err)
	}
	if len(flaky.temperatures) != 2 || flaky.temperatures[0] != 0 || flaky.temperatures[1] != RetryTemperature {
		t.Fatalf("expected greedy then retry temperature, got %v", flaky.temperatures)
	}
	if !strings.Contains(flaky.secondPrompt, "resulting node count") {
		t.Fatal("rejection reason was not fed back on the retry")
	}
}

type flakyModel struct {
	first, then  string
	temperatures []float64
	calls        int
	secondPrompt string
}

func (m *flakyModel) completeWith(_ context.Context, r completionRequest) (chatResponse, error) {
	msgs := r.Messages
	m.temperatures = append(m.temperatures, r.Temperature)
	m.calls++
	args := m.first
	if m.calls > 1 {
		args = m.then
		for _, msg := range msgs {
			if s, ok := msg.Content.(string); ok {
				m.secondPrompt += s
			}
		}
	}
	inner := &scriptedModel{tool: "submit_market_plan", args: args}
	return inner.completeWith(context.Background(), r)
}

func TestThinkingModes(t *testing.T) {
	valid := planArgs(t, 3, 1)
	invalid := planArgs(t, 99, 1)
	decide := func(mode ThinkingMode, args string, planRequired bool, n int) []completionRequest {
		frame := frameFixture()
		frame.PlanAckPending = planRequired
		store := NewTelemetryStore(8)
		model := &scriptedModel{tool: "submit_market_plan", args: args}
		agent := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch", Thinking: mode, ThinkingBudget: 500, MaxTokens: 100,
			DecisionTimeout: time.Second, ThinkingTimeout: 9 * time.Second}, store, model, &countingPoster{})
		for i := 0; i < n; i++ {
			rec := agent.DecideOnce(context.Background(), store.Add(time.Now(), frame))
			if rec.Thinking != model.requests[i].Thinking || (rec.Thinking && rec.TimeoutMS != 9000) || (!rec.Thinking && rec.TimeoutMS != 1000) {
				t.Fatalf("decision log does not match request: %+v vs %+v", rec, model.requests[i])
			}
		}
		return model.requests
	}
	if r := decide(ThinkingOff, invalid, true, 2); r[0].Thinking || r[1].Thinking || r[0].MaxTokens != 100 {
		t.Fatalf("off must never think: %+v", r)
	}
	if r := decide(ThinkingOn, valid, false, 1); !r[0].Thinking || r[0].MaxTokens != 600 || r[0].Temperature != RetryTemperature {
		t.Fatalf("on must think with budget and sampling: %+v", r)
	}
	if r := decide(ThinkingAdaptive, valid, false, 2); r[0].Thinking || r[1].Thinking {
		t.Fatalf("adaptive must not think in steady state: %+v", r)
	}
	if r := decide(ThinkingAdaptive, valid, true, 1); !r[0].Thinking {
		t.Fatal("adaptive must think when a plan is required")
	}
	if r := decide(ThinkingAdaptive, invalid, false, 2); r[0].Thinking || !r[1].Thinking {
		t.Fatalf("adaptive must think right after an invalid plan: %+v", r)
	}
	if _, err := ParseThinkingMode("low"); err == nil {
		t.Fatal("unknown thinking mode accepted")
	}
}

func TestClientSendsThinkingFlag(t *testing.T) {
	var got map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		fmt.Fprint(w, `{"choices":[{"finish_reason":"length","message":{"role":"assistant","reasoning_content":"abc"}}]}`)
	}))
	defer server.Close()
	resp, err := NewClient(ClientConfig{Endpoint: server.URL}).completeWith(context.Background(), completionRequest{Thinking: true, MaxTokens: 7})
	if err != nil {
		t.Fatal(err)
	}
	if got["chat_template_kwargs"].(map[string]any)["enable_thinking"] != true || got["max_tokens"].(float64) != 7 {
		t.Fatalf("payload: %+v", got)
	}
	if resp.Choices[0].FinishReason != "length" || resp.Choices[0].Message.ReasoningContent != "abc" {
		t.Fatalf("response: %+v", resp)
	}
}

// budgetModel runs out of tokens while thinking, then answers the forced call.
type budgetModel struct {
	inner    scriptedModel
	requests []completionRequest
}

func (m *budgetModel) completeWith(ctx context.Context, r completionRequest) (chatResponse, error) {
	m.requests = append(m.requests, r)
	if r.Thinking {
		var resp chatResponse
		resp.Choices = append(resp.Choices, struct {
			Message      chatMessage `json:"message"`
			FinishReason string      `json:"finish_reason,omitempty"`
		}{Message: chatMessage{Role: "assistant", ReasoningContent: "need one more node"}, FinishReason: "length"})
		resp.Usage.CompletionTokens = 600
		return resp, nil
	}
	return m.inner.completeWith(ctx, r)
}

func TestThinkingBudgetForcesDecision(t *testing.T) {
	frame := frameFixture()
	store := NewTelemetryStore(8)
	model := &budgetModel{inner: scriptedModel{tool: "submit_market_plan", args: planArgs(t, 3, 1)}}
	poster := &countingPoster{}
	agent := NewOTelAgent(AgentConfig{App: frame.App, Profile: "batch", Thinking: ThinkingOn, ThinkingBudget: 500, MaxTokens: 100,
		DecisionTimeout: time.Second, ThinkingTimeout: 9 * time.Second, LogThinking: true}, store, model, poster)
	rec := agent.DecideOnce(context.Background(), store.Add(time.Now(), frame))
	if len(model.requests) != 2 || model.requests[1].Thinking || model.requests[1].MaxTokens != 100 {
		t.Fatalf("expected a thinking call then a forced non-thinking call: %+v", model.requests)
	}
	last := model.requests[1].Messages[len(model.requests[1].Messages)-1]
	if s, _ := last.Content.(string); !strings.Contains(s, "need one more node") || !strings.Contains(s, "budget") {
		t.Fatalf("partial reasoning was not handed to the forced call: %+v", last)
	}
	if !rec.BudgetForced || !rec.Thinking || rec.Reasoning != "need one more node" || rec.Tool != "submit_market_plan" || rec.Outcome == PlanInvalid {
		t.Fatalf("forced decision not recorded: %+v", rec)
	}
	if rec.OutputTokens < 600 {
		t.Fatalf("output tokens must include the thinking call: %d", rec.OutputTokens)
	}
}

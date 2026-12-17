package llmautoscaler

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ToolCompleter is the model boundary: one chat completion with tools.
type ToolCompleter interface {
	completeWith(ctx context.Context, r completionRequest) (chatResponse, error)
}

// PlanPoster delivers a plan to the workload and returns its verdict.
type PlanPoster interface {
	PostPlan(ctx context.Context, plan MarketPlan) (PlanResponse, error)
}

// ThinkingMode controls Qwen3 hybrid reasoning per decision.
type ThinkingMode string

const (
	// ThinkingOff never thinks (the original behaviour, and the default).
	ThinkingOff ThinkingMode = "off"
	// ThinkingAdaptive thinks only when it matters: the workload is blocked on a
	// plan, or the previous plan was invalid or rejected.
	ThinkingAdaptive ThinkingMode = "adaptive"
	// ThinkingOn thinks on every decision.
	ThinkingOn ThinkingMode = "on"
)

func ParseThinkingMode(raw string) (ThinkingMode, error) {
	switch m := ThinkingMode(raw); m {
	case ThinkingOff, ThinkingAdaptive, ThinkingOn:
		return m, nil
	case "":
		return ThinkingOff, nil
	}
	return "", fmt.Errorf("unknown thinking mode %q (want off, adaptive, or on)", raw)
}

type AgentConfig struct {
	App                 string
	Profile             string
	DecisionTimeout     time.Duration
	MinDecisionInterval time.Duration
	IdleExit            time.Duration // exit after this long without telemetry once some was received
	StartupTimeout      time.Duration // exit if no telemetry ever arrives
	WindowHistory       int
	DecisionHistory     int
	MaxTokens           int
	MaxPromptChars      int
	Log                 io.Writer // JSONL decision log; nil disables
	Thinking            ThinkingMode
	ThinkingBudget      int           // extra completion tokens allowed when thinking
	ThinkingTimeout     time.Duration // decision timeout when thinking
	LogWindows          bool          // include the exact window digest the model saw in each log record
	LogThinking         bool          // include the model's reasoning text in each log record
}

// OTelAgent decides on every new telemetry window, one decision at a time.
type OTelAgent struct {
	cfg     AgentConfig
	store   *TelemetryStore
	model   ToolCompleter
	poster  PlanPoster
	session *Session
	logMu   sync.Mutex
	counter int

	// appliedAt is the live sequence the workload reported when it applied the
	// last plan; windows at or before it predate that plan's effects.
	appliedAt    uint64
	appliedTime  time.Time
	lastInvalid  bool
	lastRejected bool
}

// RetryTemperature is used for the decision right after an invalid one.
const RetryTemperature = 0.6

// staleAfterApply bounds how long windows are skipped after an applied plan
// that did not change any sequence-relevant state.
const staleAfterApply = 5 * time.Second

// DecisionLog is one JSONL record per decision cycle.
type DecisionLog struct {
	Time             time.Time       `json:"ts"`
	App              string          `json:"app"`
	Profile          string          `json:"profile"`
	Window           uint64          `json:"window"`
	SnapshotSequence uint64          `json:"snapshot_sequence"`
	Tick             int             `json:"tick"`
	Phase            string          `json:"phase"`
	PlanRequired     bool            `json:"plan_required"`
	PromptSHA256     string          `json:"prompt_sha256"`
	PromptChars      int             `json:"prompt_chars"`
	Thinking         bool            `json:"thinking"`
	BudgetForced     bool            `json:"budget_forced,omitempty"` // thinking hit its budget; the decision came from a follow-up call
	ReasoningChars   int             `json:"reasoning_chars,omitempty"`
	Reasoning        string          `json:"reasoning,omitempty"`
	TimeoutMS        int64           `json:"timeout_ms"`
	LatencyMS        int64           `json:"latency_ms"`
	PromptTokens     int             `json:"prompt_tokens"`
	OutputTokens     int             `json:"output_tokens"`
	Tool             string          `json:"tool,omitempty"`
	Arguments        json.RawMessage `json:"arguments,omitempty"`
	DecisionID       string          `json:"decision_id,omitempty"`
	Outcome          PlanStatus      `json:"outcome"`
	Detail           string          `json:"detail,omitempty"`
	LiveSequence     uint64          `json:"live_sequence,omitempty"`
	WindowDigest     json.RawMessage `json:"window_digest,omitempty"`
}

func NewOTelAgent(cfg AgentConfig, store *TelemetryStore, model ToolCompleter, poster PlanPoster) *OTelAgent {
	if cfg.DecisionTimeout <= 0 {
		cfg.DecisionTimeout = 3 * time.Second
	}
	if cfg.IdleExit <= 0 {
		cfg.IdleExit = 30 * time.Second
	}
	if cfg.StartupTimeout <= 0 {
		cfg.StartupTimeout = 10 * time.Minute
	}
	if cfg.WindowHistory <= 0 {
		cfg.WindowHistory = 8
	}
	if cfg.DecisionHistory <= 0 {
		cfg.DecisionHistory = 4
	}
	if cfg.MaxTokens <= 0 {
		cfg.MaxTokens = 384
	}
	if cfg.Thinking == "" {
		cfg.Thinking = ThinkingOff
	}
	if cfg.ThinkingBudget <= 0 {
		cfg.ThinkingBudget = 1024
	}
	if cfg.ThinkingTimeout <= 0 {
		cfg.ThinkingTimeout = 20 * time.Second
	}
	return &OTelAgent{cfg: cfg, store: store, model: model, poster: poster,
		session: &Session{Profile: cfg.Profile, WindowHistory: cfg.WindowHistory, DecisionHistory: cfg.DecisionHistory, MaxPromptChars: cfg.MaxPromptChars}}
}

// Decidable reports whether a window's phase admits a market decision. Once
// the workload drains, its own FSM cancels orders and releases nodes.
func Decidable(f TelemetryFrame) bool {
	switch f.Snapshot.Workload.Phase {
	case "pending", "running", "checkpointing":
		return true
	}
	return f.PlanAckPending
}

// Run decides on new windows until telemetry stops or ctx ends.
func (a *OTelAgent) Run(ctx context.Context) error {
	started := time.Now()
	check := time.NewTicker(time.Second)
	defer check.Stop()
	var lastWindow uint64
	var lastDecision time.Time
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-a.store.Notify():
		case <-check.C:
		}
		latest, ok := a.store.Latest()
		if !ok {
			if time.Since(started) > a.cfg.StartupTimeout {
				return errors.New("no telemetry received before startup timeout")
			}
			continue
		}
		if time.Since(latest.ReceivedAt) > a.cfg.IdleExit {
			log.Printf("[llm-agent] no telemetry for %s after window %d (phase %s); exiting", a.cfg.IdleExit, latest.Seq, latest.Frame.Snapshot.Workload.Phase)
			return nil
		}
		if latest.Seq == lastWindow || !Decidable(latest.Frame) {
			continue
		}
		if latest.Frame.Snapshot.Sequence <= a.appliedAt && time.Since(a.appliedTime) < staleAfterApply {
			continue
		}
		if !lastDecision.IsZero() && time.Since(lastDecision) < a.cfg.MinDecisionInterval && !latest.Frame.PlanAckPending {
			continue
		}
		lastWindow, lastDecision = latest.Seq, time.Now()
		a.DecideOnce(ctx, latest)
	}
}

// DecideOnce runs one decision cycle for w and records its outcome.
func (a *OTelAgent) DecideOnce(ctx context.Context, w Window) DecisionLog {
	f := w.Frame
	current := NewWindowDigest(w)
	var history, earlier []WindowDigest
	for _, prev := range a.store.Recent(4 * a.cfg.WindowHistory) {
		if prev.Seq < w.Seq {
			earlier = append(earlier, NewWindowDigest(prev))
		}
	}
	AnnotateWindow(&current, earlier)
	if n := a.cfg.WindowHistory - 1; len(earlier) > n {
		history = earlier[len(earlier)-n:]
	} else {
		history = earlier
	}
	messages := a.session.Messages(NewConfigBlock(f), history, current)
	rendered, _ := json.Marshal(messages)
	sum := sha256.Sum256(rendered)
	rec := DecisionLog{Time: time.Now().UTC(), App: f.App, Profile: f.Profile, Window: w.Seq, SnapshotSequence: f.Snapshot.Sequence,
		Tick: f.Tick, Phase: f.Snapshot.Workload.Phase, PlanRequired: f.PlanAckPending, PromptSHA256: hex.EncodeToString(sum[:]), PromptChars: promptChars(messages)}
	if a.cfg.LogWindows {
		rec.WindowDigest = mustJSON(current)
	}

	req := completionRequest{Messages: messages, Tools: AgentTools(f), ToolChoice: "required", MaxTokens: a.cfg.MaxTokens}
	timeout := a.cfg.DecisionTimeout
	// Greedy decoding by default; after an invalid decision a deterministic
	// model would repeat it verbatim, so sample to let the feedback take effect.
	if a.lastInvalid {
		req.Temperature = RetryTemperature
	}
	if a.shouldThink(f) {
		req.Thinking = true
		req.MaxTokens += a.cfg.ThinkingBudget
		req.Temperature = RetryTemperature // Qwen3 recommends sampling, not greedy, when thinking
		timeout = a.cfg.ThinkingTimeout
	}
	rec.Thinking, rec.TimeoutMS = req.Thinking, timeout.Milliseconds()
	decisionCtx, cancel := context.WithTimeout(ctx, timeout)
	started := time.Now()
	resp, err := a.model.completeWith(decisionCtx, req)
	cancel()
	rec.PromptTokens, rec.OutputTokens = resp.Usage.PromptTokens, resp.Usage.CompletionTokens
	if err == nil && req.Thinking && budgetExhausted(resp) {
		// Budget forcing: the thinking budget is a hard cap, not a failure. Hand
		// the partial reasoning back and ask for the decision without thinking.
		partial := resp.Choices[0].Message.ReasoningContent
		forced := req
		forced.Thinking, forced.MaxTokens = false, a.cfg.MaxTokens
		forced.Messages = append(append([]chatMessage(nil), req.Messages...), chatMessage{Role: "user", Content: budgetForcePrompt(partial)})
		forcedCtx, cancelForced := context.WithTimeout(ctx, a.cfg.DecisionTimeout)
		resp, err = a.model.completeWith(forcedCtx, forced)
		cancelForced()
		rec.BudgetForced = true
		rec.PromptTokens += resp.Usage.PromptTokens
		rec.OutputTokens += resp.Usage.CompletionTokens
		if len(resp.Choices) == 1 {
			resp.Choices[0].Message.ReasoningContent = partial
		}
	}
	rec.LatencyMS = time.Since(started).Milliseconds()
	if err != nil {
		rec.Outcome, rec.Detail = PlanHeld, "model error: "+err.Error()
		return a.finish(rec, false)
	}
	if len(resp.Choices) == 1 {
		rec.ReasoningChars = len(resp.Choices[0].Message.ReasoningContent)
		if a.cfg.LogThinking {
			rec.Reasoning = resp.Choices[0].Message.ReasoningContent
		}
	}
	if len(resp.Choices) != 1 || len(resp.Choices[0].Message.ToolCalls) != 1 {
		rec.Outcome, rec.Detail = PlanInvalid, "expected exactly one tool call"
		if len(resp.Choices) == 1 && resp.Choices[0].FinishReason == "length" {
			rec.Detail = fmt.Sprintf("completion hit the %d-token limit before a tool call (thinking=%t)", req.MaxTokens, req.Thinking)
		}
		return a.finish(rec, true)
	}
	call := resp.Choices[0].Message.ToolCalls[0]
	rec.Tool, rec.Arguments = call.Function.Name, json.RawMessage(call.Function.Arguments)
	if !json.Valid(rec.Arguments) {
		rec.Arguments = mustJSON(call.Function.Arguments)
	}
	switch call.Function.Name {
	case "hold":
		if f.PlanAckPending {
			rec.Outcome, rec.Detail = PlanInvalid, "hold is not allowed while the workload waits for a plan"
		} else {
			rec.Outcome = PlanHeld
		}
		return a.finish(rec, true)
	case "submit_market_plan":
	default:
		rec.Outcome, rec.Detail = PlanInvalid, fmt.Sprintf("unknown tool %q", call.Function.Name)
		return a.finish(rec, true)
	}
	plan, err := decodeAgentPlan(call.Function.Arguments)
	if err != nil {
		rec.Outcome, rec.Detail = PlanInvalid, "decode plan: "+err.Error()
		return a.finish(rec, true)
	}
	// Identity is the agent's, not the model's: decision IDs must be unique per
	// EA and the plan targets the window it was decided on.
	a.counter++
	plan.DecisionID = fmt.Sprintf("%s-w%d-%d", f.App, w.Seq, a.counter)
	if len(plan.DecisionID) > 128 {
		plan.DecisionID = plan.DecisionID[len(plan.DecisionID)-128:]
	}
	plan.SnapshotSequence = f.Snapshot.Sequence
	completeAgentPlan(&plan, f)
	plan.DesiredBids = MergeDesiredBids(plan.DesiredBids)
	rec.DecisionID = plan.DecisionID
	if err := ValidatePlan(f.Snapshot, plan, f.Validation()); err != nil {
		rec.Outcome, rec.Detail = PlanInvalid, "pre-validation: "+err.Error()
		return a.finish(rec, true)
	}
	if a.poster == nil {
		rec.Outcome, rec.Detail = PlanApplied, "dry run: not posted"
		return a.finish(rec, true)
	}
	verdict, err := a.poster.PostPlan(ctx, plan)
	if err != nil {
		rec.Outcome, rec.Detail = PlanError, err.Error()
		return a.finish(rec, true)
	}
	rec.Outcome, rec.Detail, rec.LiveSequence = verdict.Status, verdict.Error, verdict.LiveSequence
	if verdict.Status == PlanApplied {
		a.appliedAt, a.appliedTime = verdict.LiveSequence, time.Now()
	}
	return a.finish(rec, true)
}

// budgetExhausted reports a thinking completion that ran out of tokens
// before producing a tool call.
func budgetExhausted(resp chatResponse) bool {
	return len(resp.Choices) == 1 && resp.Choices[0].FinishReason == "length" && len(resp.Choices[0].Message.ToolCalls) == 0
}

func budgetForcePrompt(partial string) string {
	const maxChars = 6000
	if len(partial) > maxChars {
		partial = "…" + partial[len(partial)-maxChars:]
	}
	return "Your thinking budget for this decision is used up. Your reasoning so far:\n\n" + partial +
		"\n\nStop reasoning and call exactly one tool now, based on the current window."
}

func (a *OTelAgent) shouldThink(f TelemetryFrame) bool {
	switch a.cfg.Thinking {
	case ThinkingOn:
		return true
	case ThinkingAdaptive:
		return f.PlanAckPending || a.lastInvalid || a.lastRejected
	}
	return false
}

func (a *OTelAgent) finish(rec DecisionLog, remember bool) DecisionLog {
	a.lastInvalid = rec.Outcome == PlanInvalid
	a.lastRejected = rec.Outcome == PlanRejected
	if remember && rec.Tool != "" {
		a.session.Record(DecisionTurn{Window: rec.Window, Tool: rec.Tool, Arguments: rec.Arguments, Outcome: rec.Outcome, Detail: rec.Detail})
	}
	if a.cfg.Log != nil {
		line, _ := json.Marshal(rec)
		a.logMu.Lock()
		_, _ = a.cfg.Log.Write(append(line, '\n'))
		a.logMu.Unlock()
	}
	log.Printf("[llm-agent] window=%d seq=%d phase=%s thinking=%t tool=%s outcome=%s latency_ms=%d %s", rec.Window, rec.SnapshotSequence, rec.Phase, rec.Thinking, rec.Tool, rec.Outcome, rec.LatencyMS, truncate(rec.Detail, 200))
	return rec
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// HTTPPlanPoster posts plans to the workload's /managed-plan endpoint.
type HTTPPlanPoster struct {
	Endpoint string // e.g. http://app:8080/managed-plan
	Client   *http.Client
}

func (p HTTPPlanPoster) PostPlan(ctx context.Context, plan MarketPlan) (PlanResponse, error) {
	body, err := json.Marshal(plan)
	if err != nil {
		return PlanResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.Endpoint, bytes.NewReader(body))
	if err != nil {
		return PlanResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := p.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	resp, err := client.Do(req)
	if err != nil {
		return PlanResponse{}, fmt.Errorf("post plan: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return PlanResponse{}, err
	}
	var verdict PlanResponse
	if err := json.Unmarshal(raw, &verdict); err != nil || verdict.Status == "" {
		return PlanResponse{}, fmt.Errorf("plan endpoint %s: %s", resp.Status, strings.TrimSpace(string(raw)))
	}
	return verdict, nil
}

// MergeDesiredBids folds entries with the same selector and price into one bid
// with the summed count. Models often repeat each open bid separately; the plan
// is declarative, so this is the same plan in the validator's canonical form.
func MergeDesiredBids(bids []DesiredBid) []DesiredBid {
	out := make([]DesiredBid, 0, len(bids))
	index := map[string]int{}
	for _, bid := range bids {
		key := fmt.Sprintf("%s\x00%.9f\x00%s", selectorKey(bid.Selector), bid.UnitPrice, bid.Currency)
		if i, ok := index[key]; ok {
			out[i].Count += bid.Count
			continue
		}
		index[key] = len(out)
		out = append(out, bid)
	}
	return out
}

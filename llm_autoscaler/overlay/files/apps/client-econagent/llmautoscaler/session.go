package llmautoscaler

import (
	"encoding/json"
	"fmt"
	"strings"
)

// DecisionTurn is one past decision and what the workload did with it.
type DecisionTurn struct {
	Window    uint64
	Tool      string
	Arguments json.RawMessage
	Outcome   PlanStatus
	Detail    string
}

// Session is the agent's rolling conversation. It is rebuilt from bounded
// histories on every call so the prompt never outgrows one llama.cpp slot,
// while the system prompt and config block stay a stable, cacheable prefix.
type Session struct {
	Profile         string
	WindowHistory   int
	DecisionHistory int
	MaxPromptChars  int

	decisions []DecisionTurn
}

func (s *Session) Record(turn DecisionTurn) {
	s.decisions = append(s.decisions, turn)
	if keep := max(s.DecisionHistory, 0); len(s.decisions) > keep {
		s.decisions = append([]DecisionTurn(nil), s.decisions[len(s.decisions)-keep:]...)
	}
}

func (s *Session) Decisions() []DecisionTurn { return append([]DecisionTurn(nil), s.decisions...) }

// Messages builds the prompt for deciding on current, given earlier windows
// (oldest first, excluding current).
func (s *Session) Messages(config ConfigBlock, history []WindowDigest, current WindowDigest) []chatMessage {
	if n := max(s.WindowHistory-1, 0); len(history) > n {
		history = history[len(history)-n:]
	}
	decisions := s.decisions
	limit := s.MaxPromptChars
	if limit <= 0 {
		limit = 24000
	}
	for {
		msgs := s.render(config, history, decisions, current)
		if promptChars(msgs) <= limit || (len(history) == 0 && len(decisions) == 0) {
			return msgs
		}
		if len(history) > 0 {
			history = history[1:]
		} else {
			decisions = decisions[1:]
		}
	}
}

func (s *Session) render(config ConfigBlock, history []WindowDigest, decisions []DecisionTurn, current WindowDigest) []chatMessage {
	var b strings.Builder
	b.WriteString("CONFIG (static for this workload):\n")
	b.Write(mustJSON(config))
	b.WriteString("\n\nTELEMETRY HISTORY (oldest first, one window per line):\n")
	if len(history) == 0 {
		b.WriteString("(none yet)\n")
	}
	for _, w := range history {
		b.Write(mustJSON(w))
		b.WriteByte('\n')
	}
	msgs := []chatMessage{{Role: "system", Content: SystemPromptFor(s.Profile)}, {Role: "user", Content: b.String()}}
	for i, d := range decisions {
		id := fmt.Sprintf("w%d-%d", d.Window, i)
		call := toolCall{ID: id, Type: "function"}
		call.Function.Name = d.Tool
		call.Function.Arguments = string(d.Arguments)
		msgs = append(msgs,
			chatMessage{Role: "assistant", Content: "", ToolCalls: []toolCall{call}},
			chatMessage{Role: "tool", ToolCallID: id, Content: outcomeText(d)},
		)
	}
	var now strings.Builder
	now.WriteString("CURRENT WINDOW:\n")
	now.Write(mustJSON(current))
	fmt.Fprintf(&now, "\n\nDecide now for snapshot sequence %d profile %s. Call exactly one tool.", current.SnapshotSequence, s.Profile)
	if current.PlanRequiredNow {
		now.WriteString(" The workload is blocked until a plan is applied: you must call submit_market_plan.")
	}
	return append(msgs, chatMessage{Role: "user", Content: now.String()})
}

func outcomeText(d DecisionTurn) string {
	text := "outcome: " + string(d.Outcome)
	if d.Detail != "" {
		text += " (" + d.Detail + ")"
	}
	return fmt.Sprintf("%s [decided at window %d]", text, d.Window)
}

func promptChars(msgs []chatMessage) int {
	n := 0
	for _, m := range msgs {
		if s, ok := m.Content.(string); ok {
			n += len(s)
		}
		for _, c := range m.ToolCalls {
			n += len(c.Function.Arguments)
		}
	}
	return n
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

const agentPromptCommon = `You are a continuously running autoscaler for one LaissezCloud workload. Every window you receive OpenTelemetry-derived telemetry from the workload and decide, in one tool call, whether to hold or to submit a complete market plan.
Market rules: you buy nodes with limit bids and sell exact held nodes at market; every held node is billed per tick (its spend_rate) against the budget. unit_price is the most you are willing to pay per tick for a node, not a discount you ask for: other workloads compete for the same nodes, and a bid below a node type's current market price (market best_bid / best_ask) is not filled, so the workload gets no capacity. Bid what that capacity is worth to your workload given its budget, deadline and penalties. If the budget does not cover the nodes you want at market price, buy fewer nodes or a cheaper node type (affordable_new_nodes_at_market shows the most of each type the budget allows) — never lower unit_price below the market price to make a plan fit. Bids that are not filled stay open. A plan is declarative: buy lists every node you want a bid for, one entry per node (to bid for 3 H100s, list 3 H100 entries); to keep open bids, list them again with the same type, locality and exact price, as many times as their count; anything omitted is cancelled. Holdings are kept unless listed in sell_node_ids. Only sell nodes whose sellable_now is true. New nodes need cold_start_ticks before they add throughput.
Hard limits enforced by the workload (violations are rejected, nothing happens): held nodes minus sold nodes plus buy entries within [min_nodes,max_nodes]; unit_price within [min_bid,max_bid] (max_bid 0 = uncapped); for rate budgets, projected spend rate <= max_spend_rate and the sum of unit_price over buy entries <= budget.max_additional_commitment; for total/epoch budgets, CONFIG.budget_horizon decides: "completion" = (current spend rate - sold nodes + sum of buy unit_prices) times the ticks needed to finish the remaining work at the plan's throughput must be <= budget.remaining, "deadline" = the same over the whole remaining horizon plus the max_additional_commitment cap, "off" = not checked (running out of budget ends the job). Topology defaults to {"locality":"Anywhere"}; set it only to request locality relative to a held node. Currency, decision id and snapshot sequence are filled in for you.
Read the current window's warnings first. Use the history and your past decisions' outcomes: if a plan was rejected, fix the stated cause; an applied plan only places bids, so check whether open bids actually filled (unfilled_for_ticks); partial capacity now beats full capacity that never arrives, so when bids for one node type stay unfilled, buy fewer nodes or another node type; if bids stay unfilled while best_ask is above them, raise the bid or choose another node type; avoid churning (reconfiguration costs throughput). Derived values of -1 mean "infinite / not applicable". buy has at most derived.max_total_new_nodes entries in total, across all node types. Keep rationale under 15 words.`

var agentProfilePrompts = map[string]string{
	"batch": `Workload: batch job with a total budget and a deadline. Goal: finish remaining_work before deadline_ticks runs out without exhausting the budget. Missing the deadline costs slo_penalty_per_work per unfinished unit plus miss_penalty_coeff of the initial budget. Grow when derived.throughput_gap > 0 and budget runway allows; shrink expensive or slow nodes when ahead of schedule or the budget runway is shorter than the ticks needed to finish.`,
	"infer": `Workload: LLM inference service with a per-tick spend-rate budget (rate_budget) and a latency target. Goal: keep within_target_fraction high by keeping current_throughput at or above required_throughput without exceeding max_spend_rate. min_nodes is a target to grow toward, not a requirement for each plan: buy whatever capacity you can get (any node type, fewer nodes if that is what is available) and keep growing toward min_nodes; you may not sell below it. Saving money never justifies bids below the market price: unfilled bids give no throughput. Shrink when throughput comfortably exceeds demand.`,
	"train": `Workload: fault-tolerant training with a per-epoch budget and a target throughput. Nodes can only be sold while checkpoint-safe (sell_window_open). When plan_required_now is true (phase then reads checkpointing or draining) the job is paused in a reconfiguration window until your plan is applied: submit the full target cluster immediately (repeat open bids you want kept; an empty plan is valid if the current cluster is already right). Grow toward target_throughput within the epoch budget, but never beyond max_nodes counting held nodes plus bids (the target may be unreachable; then use the best nodes that fit); prefer node types with the lowest ask_per_unit_throughput.`,
}

func SystemPromptFor(profile string) string {
	return agentPromptCommon + "\n" + agentProfilePrompts[profile]
}

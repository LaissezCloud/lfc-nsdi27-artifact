package llmautoscaler

import (
	"encoding/json"
	"time"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/controlplane"
)

// BudgetKind describes how a workload's budget is renewed.
type BudgetKind string

const (
	BudgetTotal BudgetKind = "total"
	BudgetRate  BudgetKind = "rate"
	BudgetEpoch BudgetKind = "epoch"
)

// BudgetEnvelope is the authoritative spending boundary. The model may reason
// about these values, but only ValidatePlan decides whether a plan is affordable.
type BudgetEnvelope struct {
	Kind                    BudgetKind `json:"kind"`
	Remaining               float64    `json:"remaining"`
	CurrentSpendRate        float64    `json:"current_spend_rate"`
	MaxSpendRate            float64    `json:"max_spend_rate"`
	RemainingHorizonTicks   int        `json:"remaining_horizon_ticks"`
	MaxAdditionalCommitment float64    `json:"max_additional_commitment"`
	Currency                string     `json:"currency"`
}

type WorkloadView struct {
	Profile string             `json:"profile"`
	Phase   string             `json:"phase"`
	Metrics map[string]float64 `json:"metrics,omitempty"`
}

type NodeView struct {
	ID             string            `json:"id"`
	Type           string            `json:"type"`
	Topology       map[string]string `json:"topology,omitempty"`
	Ready          bool              `json:"ready"`
	Protected      bool              `json:"protected"`
	CheckpointSafe bool              `json:"checkpoint_safe"`
	Integrating    bool              `json:"integrating"`
	Draining       bool              `json:"draining"`
	UnitSpendRate  float64           `json:"unit_spend_rate"`
}

type PendingAction struct {
	ID       string `json:"id"`
	Action   string `json:"action"`
	NodeType string `json:"node_type"`
	Count    int    `json:"count"`
}

type MarketView struct {
	NodeType string  `json:"node_type"`
	Locality string  `json:"locality,omitempty"`
	RelTo    string  `json:"rel_to,omitempty"`
	BestBid  float64 `json:"best_bid"`
	BestAsk  float64 `json:"best_ask"`
	Currency string  `json:"currency"`
}

type PerformanceProfile struct {
	NodeType       string             `json:"node_type"`
	Metrics        map[string]float64 `json:"metrics"`
	ColdStartTicks float64            `json:"cold_start_ticks"`
}

// Snapshot is frozen for the complete tool-call cycle.
type Snapshot struct {
	Sequence   uint64               `json:"sequence"`
	ObservedAt time.Time            `json:"observed_at"`
	Workload   WorkloadView         `json:"workload"`
	Budget     BudgetEnvelope       `json:"budget"`
	Nodes      []NodeView           `json:"nodes"`
	Pending    []PendingAction      `json:"pending_actions,omitempty"`
	Market     []MarketView         `json:"market"`
	Profiles   []PerformanceProfile `json:"performance_profiles"`
	MinNodes   int                  `json:"min_nodes"`
	MaxNodes   int                  `json:"max_nodes"`
	// Observation preserves the stable control-plane representation for replay
	// and for future real-workload adapters. Budget remains an explicit adjunct.
	Observation controlplane.Observation `json:"observation"`
}

type ResourceSelector struct {
	Type     string            `json:"type"`
	Topology map[string]string `json:"topology,omitempty"`
}

type DesiredBid struct {
	Selector  ResourceSelector `json:"selector"`
	Count     int              `json:"count"`
	UnitPrice float64          `json:"unit_price"`
	Currency  string           `json:"currency"`
}

// MarketPlan is the model's complete, declarative output. Existing holdings
// not named in SellNodeIDs are retained; existing bids absent from DesiredBids
// are cancelled by the reconciler.
type MarketPlan struct {
	DecisionID       string             `json:"decision_id"`
	SnapshotSequence uint64             `json:"snapshot_sequence"`
	DesiredBids      []DesiredBid       `json:"desired_bids"`
	SellNodeIDs      []string           `json:"sell_node_ids"`
	Rationale        string             `json:"rationale"`
	Diagnostics      map[string]float64 `json:"diagnostics,omitempty"`
}

type DecisionRecord struct {
	SnapshotHash string           `json:"snapshot_hash"`
	Plan         MarketPlan       `json:"plan"`
	RawResponse  json.RawMessage  `json:"raw_response,omitempty"`
	ToolCalls    int              `json:"tool_calls"`
	Latency      time.Duration    `json:"latency"`
	PromptTokens int              `json:"prompt_tokens,omitempty"`
	OutputTokens int              `json:"output_tokens,omitempty"`
	Tools        []ToolInvocation `json:"tools,omitempty"`
}

type ToolInvocation struct {
	Name   string          `json:"name"`
	Result json.RawMessage `json:"result"`
}

type PlanStatus string

const (
	PlanApplied  PlanStatus = "applied"
	PlanRejected PlanStatus = "rejected"
	PlanInvalid  PlanStatus = "invalid"
	PlanError    PlanStatus = "error"
	PlanHeld     PlanStatus = "held"
)

// PlanResponse is the workload's verdict on a submitted plan.
type PlanResponse struct {
	Status       PlanStatus `json:"status"`
	DecisionID   string     `json:"decision_id,omitempty"`
	LiveSequence uint64     `json:"live_sequence"`
	Error        string     `json:"error,omitempty"`
}

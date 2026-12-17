// Package controlplane defines the stable boundary between autoscaling policy,
// workload observation, market valuation, and resource realization.
//
// Implementations may be simulated or real. Policies must remain side-effect
// free: all I/O belongs to WorkloadAdapter and ResourceProvider implementations.
package controlplane

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"
)

// ContractVersion is the major/minor interface contract implemented here.
const ContractVersion = "1.0.0"

// ComponentIdentity identifies one versioned implementation. CandidateID binds
// the implementation and parameters to an immutable experiment candidate.
type ComponentIdentity struct {
	Name        string `json:"name"`
	Version     string `json:"version"`
	CandidateID string `json:"candidate_id,omitempty"`
}

// Metric is one namespaced observation with an explicit unit.
type Metric struct {
	Name  string  `json:"name"`
	Unit  string  `json:"unit"`
	Value float64 `json:"value"`
}

// WorkloadPhase is intentionally generic enough for batch, service, and
// training workloads. Adapter-specific detail belongs in Metrics.
type WorkloadPhase string

const (
	PhasePending       WorkloadPhase = "pending"
	PhaseRunning       WorkloadPhase = "running"
	PhaseDraining      WorkloadPhase = "draining"
	PhaseCheckpointing WorkloadPhase = "checkpointing"
	PhaseComplete      WorkloadPhase = "complete"
	PhaseFailed        WorkloadPhase = "failed"
)

// ResourceSelector describes fungible capacity. Topology contains requested
// constraints such as locality or NUMA affinity, not provider-specific IDs.
type ResourceSelector struct {
	Type     string            `json:"type"`
	Topology map[string]string `json:"topology,omitempty"`
}

// Key returns a stable equality key for target de-duplication.
func (s ResourceSelector) Key() string {
	key := s.Type
	names := make([]string, 0, len(s.Topology))
	for name := range s.Topology {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		key += "\x00" + name + "=" + s.Topology[name]
	}
	return key
}

// Resource is capacity that has actually been assigned by a provider. A market
// match or submitted Slurm job is not Ready capacity until the provider says so.
type Resource struct {
	ID       string            `json:"id"`
	Type     string            `json:"type"`
	Topology map[string]string `json:"topology,omitempty"`
	Ready    bool              `json:"ready"`
}

// WorkloadSnapshot is an immutable observation produced by a WorkloadAdapter.
// Sequence must increase whenever decision-relevant state changes.
type WorkloadSnapshot struct {
	Sequence   uint64        `json:"sequence"`
	ObservedAt time.Time     `json:"observed_at"`
	Phase      WorkloadPhase `json:"phase"`
	Demand     []Metric      `json:"demand,omitempty"`
	Progress   []Metric      `json:"progress,omitempty"`
	SLO        []Metric      `json:"slo,omitempty"`
}

// MarketQuote is the current market view for a resource selector.
type MarketQuote struct {
	Selector ResourceSelector `json:"selector"`
	BestBid  float64          `json:"best_bid"`
	BestAsk  float64          `json:"best_ask"`
	Currency string           `json:"currency"`
}

// OperationState is the physical resource-provider lifecycle.
type OperationState string

const (
	OperationQueued   OperationState = "queued"
	OperationStarting OperationState = "starting"
	OperationReady    OperationState = "ready"
	OperationDraining OperationState = "draining"
	OperationReleased OperationState = "released"
	OperationFailed   OperationState = "failed"
)

// PendingOperation is included in observations so a policy does not repeatedly
// request capacity that is already queued or draining.
type PendingOperation struct {
	OperationID string           `json:"operation_id"`
	Selector    ResourceSelector `json:"selector"`
	Count       int              `json:"count"`
	State       OperationState   `json:"state"`
}

// Observation is the complete, replayable policy input.
type Observation struct {
	Workload  WorkloadSnapshot   `json:"workload"`
	Resources []Resource         `json:"resources"`
	Pending   []PendingOperation `json:"pending,omitempty"`
	Market    []MarketQuote      `json:"market,omitempty"`
}

// ResourceTarget is an absolute desired allocation. Count includes ready and
// pending capacity for this selector. Policies do not emit imperative commands.
type ResourceTarget struct {
	Selector ResourceSelector `json:"selector"`
	Count    int              `json:"count"`
}

// ScalingDecision is an autoscaler's side-effect-free output.
type ScalingDecision struct {
	DecisionID          string            `json:"decision_id"`
	ObservationSequence uint64            `json:"observation_sequence"`
	Targets             []ResourceTarget  `json:"targets"`
	Reason              string            `json:"reason"`
	Diagnostics         map[string]Metric `json:"diagnostics,omitempty"`
}

// Autoscaler maps an observation to an absolute desired allocation. Decide
// must not perform network, filesystem, process, market, or scheduler I/O.
type Autoscaler interface {
	Identity() ComponentIdentity
	Decide(context.Context, Observation) (ScalingDecision, error)
}

// ChangeDirection names the delta being valued after target reconciliation.
type ChangeDirection string

const (
	Grow   ChangeDirection = "grow"
	Shrink ChangeDirection = "shrink"
)

// QuoteRequest provides the complete replayable input to a valuation policy.
type QuoteRequest struct {
	Observation Observation      `json:"observation"`
	Direction   ChangeDirection  `json:"direction"`
	Selector    ResourceSelector `json:"selector"`
	Count       int              `json:"count"`
	Market      MarketQuote      `json:"market"`
}

// PriceQuote is willingness to pay (grow) or minimum ask (shrink).
type PriceQuote struct {
	UnitPrice float64           `json:"unit_price"`
	Currency  string            `json:"currency"`
	Reason    string            `json:"reason"`
	Metrics   map[string]Metric `json:"metrics,omitempty"`
}

// ValuationPolicy prices a reconciled change without acquiring resources.
type ValuationPolicy interface {
	Identity() ComponentIdentity
	Quote(context.Context, QuoteRequest) (PriceQuote, error)
}

// ReleasePlan describes workload work required before a resource is released.
type ReleasePlan struct {
	ResourceID     string        `json:"resource_id"`
	ReadyToRelease bool          `json:"ready_to_release"`
	RetryAfter     time.Duration `json:"retry_after,omitempty"`
	CheckpointURI  string        `json:"checkpoint_uri,omitempty"`
	Reason         string        `json:"reason,omitempty"`
}

// WorkloadAdapter is the only component that knows whether workload capacity
// is simulated or real and how to observe, ready, drain, or checkpoint it.
type WorkloadAdapter interface {
	Identity() ComponentIdentity
	Observe(context.Context) (WorkloadSnapshot, error)
	ResourceReady(context.Context, Resource) error
	PrepareRelease(context.Context, Resource) (ReleasePlan, error)
	ResourceReleased(context.Context, Resource) error
}

// ResourceRequest is idempotent. Repeating an IdempotencyKey must return the
// original operation rather than acquiring or releasing capacity twice.
type ResourceRequest struct {
	IdempotencyKey string            `json:"idempotency_key"`
	Selector       ResourceSelector  `json:"selector"`
	Count          int               `json:"count"`
	Labels         map[string]string `json:"labels,omitempty"`
}

// ResourceOperation reports physical, not merely submitted, state.
type ResourceOperation struct {
	OperationID string         `json:"operation_id"`
	State       OperationState `json:"state"`
	Resources   []Resource     `json:"resources,omitempty"`
	Message     string         `json:"message,omitempty"`
	Retryable   bool           `json:"retryable,omitempty"`
}

// ResourceProvider realizes capacity. A simulated inventory, a Slurm pilot
// allocation, and independent Slurm jobs are separate implementations.
type ResourceProvider interface {
	Identity() ComponentIdentity
	Acquire(context.Context, ResourceRequest) (ResourceOperation, error)
	Release(context.Context, ResourceRequest) (ResourceOperation, error)
	Poll(context.Context, string) (ResourceOperation, error)
}

// ValidateDecision rejects stale or ambiguous policy output before it reaches
// a reconciler, market, or resource provider.
func ValidateDecision(observation Observation, decision ScalingDecision) error {
	if decision.DecisionID == "" {
		return errors.New("decision_id is required")
	}
	if decision.ObservationSequence != observation.Workload.Sequence {
		return fmt.Errorf("stale decision: observed sequence %d, decision sequence %d",
			observation.Workload.Sequence, decision.ObservationSequence)
	}
	seen := make(map[string]struct{}, len(decision.Targets))
	for _, target := range decision.Targets {
		if target.Selector.Type == "" {
			return errors.New("resource target type is required")
		}
		if target.Count < 0 {
			return errors.New("resource target count cannot be negative")
		}
		key := target.Selector.Key()
		if _, exists := seen[key]; exists {
			return fmt.Errorf("duplicate resource target %q", target.Selector.Type)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// ValidateResourceRequest rejects operations that cannot be safely retried.
func ValidateResourceRequest(request ResourceRequest) error {
	if request.IdempotencyKey == "" {
		return errors.New("idempotency_key is required")
	}
	if request.Selector.Type == "" {
		return errors.New("resource selector type is required")
	}
	if request.Count <= 0 {
		return errors.New("resource request count must be positive")
	}
	return nil
}

// ValidateResourceOperation enforces readiness semantics shared by simulated
// and real providers.
func ValidateResourceOperation(operation ResourceOperation) error {
	if operation.OperationID == "" {
		return errors.New("operation_id is required")
	}
	if operation.State == OperationReady {
		if len(operation.Resources) == 0 {
			return errors.New("ready operation must contain resources")
		}
		for _, resource := range operation.Resources {
			if resource.ID == "" || resource.Type == "" || !resource.Ready {
				return errors.New("ready operation contains an unready resource")
			}
		}
	}
	return nil
}

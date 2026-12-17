// Package policyadapter joins a simulated workload's policy view with its
// economic agent's market state, for LLM autoscalers that run in-process or as
// telemetry-driven sidecars.
package policyadapter

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	AF "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/controlplane"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
)

// unlistedRetry is how long a node type whose order book lookup failed is left
// out before it is looked up again.
const unlistedRetry = 30 * time.Second

type SnapshotSource struct {
	Sim          AF.ExternalPolicySimulator
	Agent        *EA.EA
	mu           sync.Mutex
	unlisted     map[string]time.Time
	sequence     uint64
	materialHash [32]byte
}

func (s *SnapshotSource) Snapshot(ctx context.Context) (llmautoscaler.Snapshot, error) {
	view := s.Sim.PolicyView()
	state := s.Agent.MarketStateSnapshot()
	nodePolicy := make(map[string]AF.PolicyNode, len(view.Nodes))
	for _, node := range view.Nodes {
		nodePolicy[node.ID] = node
	}
	nodes := make([]llmautoscaler.NodeView, 0, len(state.Holdings))
	for _, held := range state.Holdings {
		policy := nodePolicy[held.NodeID]
		nodes = append(nodes, llmautoscaler.NodeView{
			ID: held.NodeID, Type: BaseType(held.NodeID), Topology: policy.Topology, Ready: true,
			Protected: time.Now().Before(held.ProtectedUntil), CheckpointSafe: policy.CheckpointSafe,
			Integrating: policy.Integrating, Draining: held.ShrinkInProgress, UnitSpendRate: math.Max(held.Book.BestBid, 0),
		})
	}
	pending := make([]llmautoscaler.PendingAction, 0, len(state.Orders))
	for _, order := range state.Orders {
		pending = append(pending, llmautoscaler.PendingAction{ID: order.ID, Action: strings.ToLower(order.Info.Side), NodeType: order.Info.Instrument, Count: 1})
	}
	market := make([]llmautoscaler.MarketView, 0, len(view.Profiles))
	profiles := make([]llmautoscaler.PerformanceProfile, 0, len(view.Profiles))
	for _, profile := range view.Profiles {
		if s.skipUnlisted(profile.NodeType) {
			continue
		}
		book, err := s.Agent.MarketBook(ctx, profile.NodeType, "Anywhere", "")
		if err != nil {
			var transport *url.Error
			if errors.As(err, &transport) || ctx.Err() != nil {
				// The market did not answer; this says nothing about the type.
				return llmautoscaler.Snapshot{}, fmt.Errorf("market book %s: %w", profile.NodeType, err)
			}
			// The market answered with an error status: workload profiles name
			// types the cluster may not offer (e.g. A10 on the micro cluster).
			// Like the train FSM's catalogue discovery, leave them out: they are
			// neither quoted nor biddable.
			s.markUnlisted(profile.NodeType, err)
			continue
		}
		market = append(market, llmautoscaler.MarketView{NodeType: profile.NodeType, Locality: "Anywhere", BestBid: book.BestBid, BestAsk: book.BestAsk, Currency: "credits"})
		profiles = append(profiles, llmautoscaler.PerformanceProfile{NodeType: profile.NodeType, Metrics: map[string]float64{"throughput_per_tick": profile.Throughput}, ColdStartTicks: profile.ColdStartTicks})
	}
	if len(profiles) == 0 && len(view.Profiles) > 0 {
		return llmautoscaler.Snapshot{}, fmt.Errorf("no profiled node type is listed by the market")
	}
	currentSpend := s.Agent.BillingSnapshot()
	maxRate := view.MaxSpendRate
	maxCommit := view.Budget
	if view.HorizonTicks > 0 && view.BudgetKind != "rate" {
		maxCommit = view.Budget / float64(view.HorizonTicks)
	}
	if view.BudgetKind == "rate" {
		maxCommit = view.MaxSpendRate
	}
	sequence := s.NextSequence(struct {
		Phase        string
		Nodes        []llmautoscaler.NodeView
		Pending      []llmautoscaler.PendingAction
		Market       []llmautoscaler.MarketView
		Profiles     []llmautoscaler.PerformanceProfile
		BudgetKind   string
		MaxSpendRate float64
		MinNodes     int
		MaxNodes     int
	}{view.Phase, nodes, pending, market, profiles, view.BudgetKind, maxRate, view.MinNodes, view.MaxNodes})
	observedAt := time.Now().UTC()
	metrics := NamespaceMetrics(view.Profile, view.Metrics)
	snapshot := llmautoscaler.Snapshot{
		Sequence: sequence, ObservedAt: observedAt,
		Workload: llmautoscaler.WorkloadView{Profile: view.Profile, Phase: view.Phase, Metrics: metrics},
		Budget: llmautoscaler.BudgetEnvelope{Kind: llmautoscaler.BudgetKind(view.BudgetKind), Remaining: view.Budget,
			CurrentSpendRate: currentSpend, MaxSpendRate: maxRate, RemainingHorizonTicks: view.HorizonTicks,
			MaxAdditionalCommitment: math.Max(maxCommit, 0), Currency: "credits"},
		Nodes: nodes, Pending: pending, Market: market, Profiles: profiles, MinNodes: view.MinNodes, MaxNodes: view.MaxNodes,
	}
	snapshot.Observation = MakeControlPlaneObservation(snapshot)
	return snapshot, nil
}

func (s *SnapshotSource) NextSequence(material any) uint64 {
	raw, _ := json.Marshal(material)
	hash := sha256.Sum256(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sequence == 0 || hash != s.materialHash {
		s.sequence++
		s.materialHash = hash
	}
	return s.sequence
}

type PlanExecutor struct {
	Agent *EA.EA
	Sim   AF.ExternalPolicySimulator
}

func (e PlanExecutor) ApplyMarketPlan(ctx context.Context, plan llmautoscaler.MarketPlan) error {
	view := e.Sim.PolicyView()
	safety := make(map[string]AF.PolicyNode, len(view.Nodes))
	for _, node := range view.Nodes {
		safety[node.ID] = node
	}
	for _, id := range plan.SellNodeIDs {
		node, ok := safety[id]
		if !ok || node.Integrating || !node.CheckpointSafe {
			return fmt.Errorf("node %q became unsafe before execution", id)
		}
	}
	if err := e.Agent.ApplyMarketPlan(ctx, plan); err != nil {
		return err
	}
	e.Sim.AcknowledgePolicyPlan()
	return nil
}

func BaseType(id string) string {
	if i := strings.IndexByte(id, '_'); i >= 0 {
		return id[:i]
	}
	return id
}
func NamespaceMetrics(profile string, in map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(in))
	for name, value := range in {
		out[profile+"."+name] = value
	}
	return out
}

func MakeControlPlaneObservation(snapshot llmautoscaler.Snapshot) controlplane.Observation {
	metrics := make([]controlplane.Metric, 0, len(snapshot.Workload.Metrics))
	names := make([]string, 0, len(snapshot.Workload.Metrics))
	for name := range snapshot.Workload.Metrics {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		metrics = append(metrics, controlplane.Metric{Name: name, Unit: MetricUnit(name), Value: snapshot.Workload.Metrics[name]})
	}
	resources := make([]controlplane.Resource, 0, len(snapshot.Nodes))
	for _, node := range snapshot.Nodes {
		resources = append(resources, controlplane.Resource{ID: node.ID, Type: node.Type, Topology: node.Topology, Ready: node.Ready})
	}
	pending := make([]controlplane.PendingOperation, 0, len(snapshot.Pending))
	for _, action := range snapshot.Pending {
		pending = append(pending, controlplane.PendingOperation{OperationID: action.ID, Selector: controlplane.ResourceSelector{Type: action.NodeType}, Count: action.Count, State: controlplane.OperationQueued})
	}
	market := make([]controlplane.MarketQuote, 0, len(snapshot.Market))
	for _, quote := range snapshot.Market {
		market = append(market, controlplane.MarketQuote{Selector: controlplane.ResourceSelector{Type: quote.NodeType, Topology: map[string]string{"locality": quote.Locality, "rel_to": quote.RelTo}}, BestBid: quote.BestBid, BestAsk: quote.BestAsk, Currency: quote.Currency})
	}
	return controlplane.Observation{Workload: controlplane.WorkloadSnapshot{Sequence: snapshot.Sequence, ObservedAt: snapshot.ObservedAt, Phase: controlplane.WorkloadPhase(snapshot.Workload.Phase), Progress: metrics}, Resources: resources, Pending: pending, Market: market}
}

func MetricUnit(name string) string {
	switch {
	case strings.Contains(name, "fraction"):
		return "ratio"
	case strings.Contains(name, "throughput"):
		return "work/tick"
	case strings.Contains(name, "tick"), strings.Contains(name, "deadline"):
		return "tick"
	case strings.Contains(name, "epoch"), strings.Contains(name, "request"):
		return "count"
	default:
		return "work"
	}
}

func (s *SnapshotSource) skipUnlisted(nodeType string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	since, ok := s.unlisted[nodeType]
	return ok && time.Since(since) < unlistedRetry
}

func (s *SnapshotSource) markUnlisted(nodeType string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unlisted == nil {
		s.unlisted = map[string]time.Time{}
	}
	if _, seen := s.unlisted[nodeType]; !seen {
		log.Printf("[policyadapter] leaving out node type %s: market book unavailable: %v", nodeType, err)
	}
	s.unlisted[nodeType] = time.Now()
}

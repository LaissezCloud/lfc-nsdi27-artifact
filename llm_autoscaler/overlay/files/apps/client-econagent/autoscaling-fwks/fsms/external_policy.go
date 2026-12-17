package fsms

import (
	"context"
	"sort"
	"strconv"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

type PolicyNode struct {
	ID             string
	Type           string
	Integrating    bool
	CheckpointSafe bool
	Topology       map[string]string
}

type PolicyProfile struct {
	NodeType       string
	Throughput     float64
	ColdStartTicks float64
}

// PolicyView contains workload-owned state. Market-owned state is joined by
// the command adapter from EA.MarketStateSnapshot.
type PolicyView struct {
	Profile      string
	Phase        string
	Tick         int
	Interval     int
	Metrics      map[string]float64
	BudgetKind   string
	Budget       float64
	MaxSpendRate float64
	HorizonTicks int
	MinNodes     int
	MaxNodes     int
	Nodes        []PolicyNode
	Profiles     []PolicyProfile
	// Config carries the workload's configured parameters (budgets, targets,
	// limits, reconfiguration scales) for adapters that export them.
	Config map[string]float64
	// PlanAckPending is true while the workload is blocked waiting for an
	// external plan to be applied (train checkpoint/reconfiguration windows).
	PlanAckPending bool
}

type ExternalPolicySimulator interface {
	Simulate(context.Context)
	Stop()
	PolicyView() PolicyView
	PolicyEvents() <-chan struct{}
	AcknowledgePolicyPlan()
	SetEAEndpoint(string)
	SetMarketEndpoint(string)
}

func EnableExternalPolicy(sim ExternalPolicySimulator) ExternalPolicySimulator {
	switch s := sim.(type) {
	case *BatchSLOSimulator:
		s.externalPolicy = true
	case *LLMInferSimulator:
		s.externalPolicy = true
	case *FTTrainSimulator:
		s.externalPolicy = true
	}
	return sim
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
func (s *BatchSLOSimulator) signalPolicyEvent() { signal(s.policyEvents) }
func (s *LLMInferSimulator) signalPolicyEvent() { signal(s.policyEvents) }
func (s *FTTrainSimulator) signalPolicyEvent()  { signal(s.policyEvents) }

func (s *BatchSLOSimulator) PolicyEvents() <-chan struct{} { return s.policyEvents }
func (s *LLMInferSimulator) PolicyEvents() <-chan struct{} { return s.policyEvents }
func (s *FTTrainSimulator) PolicyEvents() <-chan struct{}  { return s.policyEvents }

func (s *BatchSLOSimulator) SetEAEndpoint(v string)     { s.eaapi.BaseURL = v }
func (s *LLMInferSimulator) SetEAEndpoint(v string)     { s.eaapi.BaseURL = v }
func (s *FTTrainSimulator) SetEAEndpoint(v string)      { s.eaapi.BaseURL = v }
func (s *BatchSLOSimulator) SetMarketEndpoint(v string) { s.eaapi.PASSTHROUGH_BaseURL = v }
func (s *LLMInferSimulator) SetMarketEndpoint(v string) { s.eaapi.PASSTHROUGH_BaseURL = v }
func (s *FTTrainSimulator) SetMarketEndpoint(v string)  { s.eaapi.PASSTHROUGH_BaseURL = v }

func (s *BatchSLOSimulator) AcknowledgePolicyPlan() {}
func (s *LLMInferSimulator) AcknowledgePolicyPlan() {}
func (s *FTTrainSimulator) AcknowledgePolicyPlan() {
	s.mu.Lock()
	s.externalPlanAck = true
	s.mu.Unlock()
	s.signalPolicyEvent()
}

func clusterPolicyNodes(c Cluster, integrating map[string]struct{}, checkpointSafe bool) []PolicyNode {
	nodes := make([]PolicyNode, 0, len(c.nodes))
	for id := range c.nodes {
		_, pending := integrating[id]
		info := c.nodes[id]
		nodes = append(nodes, PolicyNode{ID: id, Type: nodeBaseType(id), Integrating: pending, CheckpointSafe: checkpointSafe && !pending,
			Topology: map[string]string{"scale_out": fmtInt(info.ScaleOutID), "scale_up": fmtInt(info.ScaleUpID), "socket": fmtInt(info.SocketID), "numa": fmtInt(info.NumaID)}})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	return nodes
}

func (s *BatchSLOSimulator) PolicyView() PolicyView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	profiles := make([]PolicyProfile, 0, len(batchPreferredNodeTypes))
	for _, typ := range batchPreferredNodeTypes {
		profiles = append(profiles, PolicyProfile{NodeType: typ, Throughput: per_interval_utility[typ], ColdStartTicks: s.Cold_start_time(EA.NodeSpec{NodeType: typ})})
	}
	return PolicyView{Profile: "batch", Phase: batchPhase(s.State), Tick: s.Tick, Interval: s.Interval,
		Metrics:    map[string]float64{"remaining_work": s.work2do, "total_work": s.work2dof, "deadline_ticks": float64(s.deadline), "current_throughput": s.Current_work_per_time(), "committed_throughput": s.Committed_work_per_time(), "slo_penalty": s.penalty},
		BudgetKind: "total", Budget: s.budget, HorizonTicks: max(s.deadline, 0), MinNodes: 0, MaxNodes: s.maxNodes,
		Nodes: clusterPolicyNodes(s.cluster, nil, true), Profiles: profiles,
		Config: map[string]float64{"initial_budget": s.initialBudget, "total_work": s.work2dof, "initial_deadline_ticks": float64(s.deadline + s.Tick),
			"slo_penalty_per_work": s.penalty, "miss_penalty_coeff": s.missPenaltyCoeff, "max_nodes": float64(s.maxNodes), "min_nodes": 0,
			"start_delay_seconds": float64(s.start_time), "interval_ticks": float64(s.Interval),
			"runtime_reconfig_scale": s.runtimeReconfigScale, "pricing_reconfig_scale": s.pricingReconfigScale}}
}

func (s *LLMInferSimulator) PolicyView() PolicyView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	profiles := make([]PolicyProfile, 0, len(LLMInfer_per_interval_utility))
	for typ, throughput := range LLMInfer_per_interval_utility {
		profiles = append(profiles, PolicyProfile{NodeType: typ, Throughput: throughput, ColdStartTicks: s.Cold_start_time(EA.NodeSpec{NodeType: typ})})
	}
	sort.Slice(profiles, func(i, j int) bool { return profiles[i].NodeType < profiles[j].NodeType })
	return PolicyView{Profile: "infer", Phase: inferPhase(s.State), Tick: s.Tick, Interval: s.Interval,
		Metrics:    map[string]float64{"remaining_work": s.work2do, "completed_requests": s.workdone, "current_throughput": s.Current_work_per_time(), "required_throughput": s.Required_work_per_time(), "latency_target_ticks": s.latencyTarget, "within_target_fraction": s.currWithinTargetRate},
		BudgetKind: "rate", Budget: s.budget, MaxSpendRate: s.budget, MinNodes: s.minNodeCount, MaxNodes: 64,
		Nodes: clusterPolicyNodes(s.cluster, nil, true), Profiles: profiles,
		Config: map[string]float64{"rate_budget": s.budget, "latency_target_ticks": s.latencyTarget, "min_nodes": float64(s.minNodeCount), "max_nodes": 64,
			"initial_deadline_ticks": float64(s.deadline + s.Tick), "slo_penalty_per_work": s.penalty,
			"start_delay_seconds": float64(s.start_time), "interval_ticks": float64(s.Interval),
			"runtime_reconfig_scale": s.runtimeReconfigScale, "pricing_reconfig_scale": s.pricingReconfigScale}}
}

func (s *FTTrainSimulator) PolicyView() PolicyView {
	s.mu.RLock()
	defer s.mu.RUnlock()
	profiles := make([]PolicyProfile, 0, len(FTTrain_per_interval_tput))
	for typ, throughput := range FTTrain_per_interval_tput {
		profiles = append(profiles, PolicyProfile{NodeType: typ, Throughput: throughput, ColdStartTicks: s.Cold_start_time(EA.NodeSpec{NodeType: typ})})
	}
	sort.Slice(profiles, func(i, j int) bool { return profiles[i].NodeType < profiles[j].NodeType })
	safe := s.State == FTTrainStateCheckpointing || s.State == FTTrainStateReconfiguring || s.State == FTTrainStateDone || s.State == FTTrainStateTimedOut
	return PolicyView{Profile: "train", Phase: trainPhase(s.State), Tick: s.Tick, Interval: s.Interval,
		Metrics:    map[string]float64{"remaining_epoch_work": s.work2do, "epoch_work": s.workPepo, "epoch_progress": s.epochProgress, "epochs_remaining": float64(s.epochs), "current_throughput": s.Current_work_per_time(), "target_throughput": s.targetTput},
		BudgetKind: "epoch", Budget: s.budget, HorizonTicks: int(s.work2do / max(s.Current_work_per_time(), 1)), MinNodes: 0, MaxNodes: 3,
		Nodes: clusterPolicyNodes(s.cluster, s.pendingIntegration, safe), Profiles: profiles,
		Config: map[string]float64{"budget_per_epoch": s.budgPepo, "work_per_epoch": s.workPepo,
			"target_throughput": s.targetTput, "checkpoint_every_epochs": float64(s.chkpFreq), "topology_aware": boolFloat(s.topologyAware),
			"max_nodes": 3, "min_nodes": 0, "start_delay_seconds": float64(s.start_time), "interval_ticks": float64(s.Interval),
			"runtime_reconfig_scale": s.runtimeReconfigScale, "pricing_reconfig_scale": s.pricingReconfigScale},
		PlanAckPending: s.externalPolicy && !s.externalPlanAck && (s.State == FTTrainStateCheckpointing || s.State == FTTrainStateReconfiguring)}
}

func batchPhase(s BatchSLOState) string {
	return []string{"pending", "running", "draining", "failed", "failed", "complete"}[int(s)]
}
func inferPhase(s LLMInferState) string {
	return []string{"pending", "running", "draining", "complete"}[int(s)]
}
func trainPhase(s FTTrainState) string {
	return []string{"pending", "running", "checkpointing", "draining", "draining", "failed", "complete"}[int(s)]
}

func fmtInt(v int) string { return strconv.Itoa(v) }

func boolFloat(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

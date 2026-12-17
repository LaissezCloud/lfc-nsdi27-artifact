package fsms

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type BatchSLOState int

const (
	BatchSLOStateIdle BatchSLOState = iota
	BatchSLOStateRunning
	BatchSLOStateDone
	BatchSLOStateBankrupt
	BatchSLOStateDeadlined
	BatchSLOStateFinished
)

type BatchSLOSimulator struct {
	mu         sync.RWMutex
	start_time int
	Interval   int
	Tick       int
	State      BatchSLOState
	closeSim   bool
	cluster    Cluster
	ea_is_up   bool
	legacy     bool
	grow_blk   bool
	eaapi      *EAClient

	work2dof             float64
	work2do              float64
	deadline             int     // in Ticks
	penalty              float64 // in cost per work
	budget               float64
	initialBudget        float64
	missPenaltyCoeff     float64
	runtimeReconfigScale float64
	pricingReconfigScale float64
	reconfig             runtimeReconfigTracker
	rng                  *rand.Rand
	maxNodes             int
	externalPolicy       bool
	policyEvents         chan struct{}
}

const defaultBatchMissPenaltyCoeff = 0.2

// batchMaxNodes is the per-instance node cap. It used to be hard-coded 3,
// which capped real demand well below the cluster and kept the "ratio 2.0"
// eq1_2 experiment from actually oversubscribing. It is now env-configurable
// (BATCH_APP_MAX_NODES) so experiment configs can demand-responsive-scale the
// app footprint without a code change per scenario. Default 4 is the first
// demand step up (2 instances x 4 H100 = 8 H100 requested vs 2 supplied).
func batchMaxNodes() int {
	raw := os.Getenv("BATCH_APP_MAX_NODES")
	if raw == "" {
		return 4
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 1 {
		log.Printf("[batchslo_fsm] invalid BATCH_APP_MAX_NODES=%q; using default 4", raw)
		return 4
	}
	return parsed
}

func batchMissPenaltyCoeff() float64 {
	raw := os.Getenv("BATCH_SLO_MISS_PENALTY_COEFF")
	if raw == "" {
		return defaultBatchMissPenaltyCoeff
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || parsed < 0 {
		log.Printf("[batchslo_fsm] invalid BATCH_SLO_MISS_PENALTY_COEFF=%q; using default %.3f", raw, defaultBatchMissPenaltyCoeff)
		return defaultBatchMissPenaltyCoeff
	}
	return parsed
}

func (s *BatchSLOSimulator) completedWork() float64 {
	completed := s.work2dof - max(s.work2do, 0)
	return min(max(completed, 0), s.work2dof)
}

var per_interval_utility = map[string]float64{
	"H100": 1.0,
	"A100": 0.8,
	"A10":  0.2,
	"L4":   0.1,
}

var batchPreferredNodeTypes = []string{"H100", "A100", "A10", "L4"}

func (s *BatchSLOSimulator) Get_machtype_work_per_time(machtype string) float64 {
	return per_interval_utility[machtype]
}

func (s *BatchSLOSimulator) projectedWorkPerTime(n EA.NodeSpec, gs string) float64 {
	current := s.Committed_work_per_time()
	machtype := n.NodeType
	if idx := strings.Index(n.NodeType, "_"); idx != -1 {
		machtype = n.NodeType[:idx]
	}
	nodeUtil := s.Get_machtype_work_per_time(machtype)

	switch gs {
	case "GROW":
		return current + nodeUtil
	case "SHRINK":
		return max(0.0, current-nodeUtil)
	default:
		return current
	}
}

func (s *BatchSLOSimulator) utilityGapForWorkRate(rate float64) float64 {
	return max(0.0, s.Remaining_work()-float64(max(s.Remaining_time(), 0))*rate)
}

func (s *BatchSLOSimulator) Current_utility_gap() float64 {
	return s.utilityGapForWorkRate(s.Committed_work_per_time())
}

func (s *BatchSLOSimulator) Value_per_utility_gap_for_gap(gap float64) float64 {
	base := s.SLO_penalty()
	if gap <= 0 {
		return base
	}
	remainingWork := max(s.Remaining_work(), 1.0)
	missPenaltyPerGap := (s.missPenaltyCoeff * s.initialBudget) / remainingWork
	return base + missPenaltyPerGap
}

func (s *BatchSLOSimulator) Value_per_utility_gap() float64 {
	return s.Value_per_utility_gap_for_gap(s.Current_utility_gap())
}

func (s *BatchSLOSimulator) Profiled_marginal_utility(n EA.NodeSpec, gs string) float64 {
	currentGap := s.Current_utility_gap()
	projectedGap := s.utilityGapForWorkRate(s.projectedWorkPerTime(n, gs))

	switch gs {
	case "GROW":
		return max(0.0, currentGap-projectedGap)
	case "SHRINK":
		return max(0.0, projectedGap-currentGap)
	default:
		return 0.0
	}
}

func (s *BatchSLOSimulator) Node_redundant(_ EA.NodeSpec) bool {
	return false
}

func (s *BatchSLOSimulator) Budget_per_deadline() float64 {
	return s.budget
}

func NewBatchSLOSimulator(interval int, _legacy bool) *BatchSLOSimulator {
	r := newDeterministicRand("batch-app")
	// A single H100 costs 12 per tick on the micro cluster, so ~1500 budget
	// is enough to carry the observed 50-149 unit workloads to completion.
	initialBudget := 1500.0 + float64(r.Intn(10))
	return &BatchSLOSimulator{
		start_time:           r.Intn(5),
		Interval:             interval,
		Tick:                 0,                 // every simulation loop, Tick += Interval
		State:                BatchSLOStateIdle, // initial state
		closeSim:             false,
		cluster:              Cluster{nodes: make(map[string]NodeInfo)},
		eaapi:                NewEAClient("http://localhost:8080"),
		legacy:               _legacy,
		work2dof:             50 + float64(r.Intn(100)),
		deadline:             100 + r.Intn(300),
		penalty:              r.Float64() + 0.5, // between 0.5 and 1.5 per unit of utility gap
		budget:               initialBudget,
		initialBudget:        initialBudget,
		missPenaltyCoeff:     batchMissPenaltyCoeff(),
		runtimeReconfigScale: runtimeReconfigScale(),
		pricingReconfigScale: pricingReconfigScale(),
		reconfig:             newRuntimeReconfigTracker(),
		rng:                  r,
		maxNodes:             batchMaxNodes(),
		policyEvents:         make(chan struct{}, 1),
	}
}

func (s *BatchSLOSimulator) PrintInfo() {
	fmt.Printf("[BatchSLOSimulator]\n"+
		"Start Time : %d\n"+
		"Interval : %d\n"+
		"Tick     : %d\n"+
		"State    : %d\n"+
		"closeSim : %t\n"+
		"ea_is_up : %t\n"+
		"legacy   : %v\n"+
		"work2dof : %f\n"+
		"deadline : %d\n"+
		"penalty  : %f\n"+
		"missPenaltyCoeff : %f\n"+
		"runtimeReconfigScale : %f\n"+
		"pricingReconfigScale : %f\n"+
		"budget   : %f\n",
		s.start_time,
		s.Interval,
		s.Tick,
		s.State,
		s.closeSim,
		s.ea_is_up,
		s.legacy,
		s.work2dof,
		s.deadline,
		s.penalty,
		s.missPenaltyCoeff,
		s.runtimeReconfigScale,
		s.pricingReconfigScale,
		s.budget)
}

func (s *BatchSLOSimulator) GetState() BatchSLOState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.State
}

func (s *BatchSLOSimulator) debugClusterSnapshotLocked(reason string) {
	nodes := make([]string, 0, len(s.cluster.nodes))
	for node := range s.cluster.nodes {
		nodes = append(nodes, node)
	}
	sort.Strings(nodes)
	log.Printf("[batchslo_fsm state] reason=%s tick=%d state=%d nodes=%v grow_blk=%t reconfig=%v work2do=%.3f deadline=%d budget=%.3f completed=%.3f",
		reason,
		s.Tick,
		s.State,
		nodes,
		s.grow_blk,
		s.reconfig.snapshot(),
		s.work2do,
		s.deadline,
		s.budget,
		s.completedWork(),
	)
}

func (s *BatchSLOSimulator) listenEvents(ctx context.Context, url string) error {
	req, _ := http.NewRequestWithContext(ctx, "GET", url, nil)
	req.Header.Set("Accept", "text/event-stream")
	resp, err := http.DefaultClient.Do(req)
	fmt.Printf("[Check 4 event]\n")
	if err != nil {
		return err
	}
	defer func() {
		resp.Body.Close()
		s.ea_is_up = false
	}()

	type ev struct {
		Instrument string `json:"instrument"`
		Type       string `json:"type"`
		Locality   string `json:"locality"`
		RelativeTo string `json:"relativeTo"`
	}

	sc := bufio.NewScanner(resp.Body)
	var buf strings.Builder

	fmt.Printf("[Scan event]\n")
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, ":") { // heartbeat
			s.ea_is_up = true
			continue
		}
		if strings.HasPrefix(line, "data:") {
			if buf.Len() > 0 {
				buf.WriteByte('\n')
			}
			buf.WriteString(strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			continue
		}
		if line == "" && buf.Len() > 0 { // end of event
			//fmt.Printf("[Got event] %s\n", buf.String())
			var e ev
			if json.Unmarshal([]byte(buf.String()), &e) == nil {
				s.mu.Lock()
				switch e.Type {
				case "node.added":
					// Remember that the locality only matches your request. You may get a node that is in fact more local, but you the user wouldn't know that.
					var d NodeInfo
					fmt.Printf("Adding Node %s with Locality: %s relative to %s\n", e.Instrument, e.Locality, e.RelativeTo)
					switch e.Locality {
					case "ScaleOut":
						rd := s.cluster.nodes[e.RelativeTo]
						d.ScaleOutID = rd.ScaleOutID
						d.ScaleUpID = s.cluster.nextScaleUp()
						d.SocketID = s.cluster.nextSocket()
						d.NumaID = s.cluster.nextNuma()
					case "ScaleUp":
						rd := s.cluster.nodes[e.RelativeTo]
						d.ScaleOutID = rd.ScaleOutID
						d.ScaleUpID = rd.ScaleUpID
						d.SocketID = s.cluster.nextSocket()
						d.NumaID = s.cluster.nextNuma()
					case "SameSocket":
						rd := s.cluster.nodes[e.RelativeTo]
						d.ScaleOutID = rd.ScaleOutID
						d.ScaleUpID = rd.ScaleUpID
						d.SocketID = rd.SocketID
						d.NumaID = s.cluster.nextNuma()
					case "SameNUMA":
						rd := s.cluster.nodes[e.RelativeTo]
						d = rd
					default:
						d = NodeInfo{
							ScaleOutID: s.cluster.nextScaleOut(),
							ScaleUpID:  s.cluster.nextScaleUp(),
							SocketID:   s.cluster.nextSocket(),
							NumaID:     s.cluster.nextNuma(),
						}
					}
					_, d.Span = EA.Tracer.Start(ctx, fmt.Sprintf("get_%s", e.Instrument),
						trace.WithAttributes(
							attribute.Int("scale_out_id", d.ScaleOutID),
							attribute.Int("scale_up_id", d.ScaleUpID),
							attribute.Int("socket_id", d.SocketID),
							attribute.Int("numa_id", d.NumaID),
						),
					)
					s.cluster.nodes[e.Instrument] = d
					s.grow_blk = false
					s.reconfig.start(
						e.Instrument,
						scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: e.Instrument}), s.runtimeReconfigScale),
						"node_added",
					)
					fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
					s.debugClusterSnapshotLocked("node_added")
				case "node.removed":
					s.reconfig.end(e.Instrument, "node_removed")
					if info, ok := s.cluster.nodes[e.Instrument]; ok {
						if info.Span != nil {
							info.Span.End()
						}
						delete(s.cluster.nodes, e.Instrument)
						fmt.Println("removed: ", e.Instrument)
						s.debugClusterSnapshotLocked("node_removed")
					} else {
						log.Printf("[batchslo_fsm] ignoring duplicate remove for %s", e.Instrument)
						s.debugClusterSnapshotLocked("node_removed_duplicate")
					}
				}
				s.mu.Unlock()
			}
		}
		buf.Reset()
	}
	return sc.Err()
}

func (s *BatchSLOSimulator) clusterMustGrow(ctx context.Context) {
	var lastErr error
	for _, gpu := range batchPreferredNodeTypes {
		if _, err := s.eaapi.Grow(ctx, gpu, "Anywhere", ""); err != nil {
			lastErr = err
			log.Printf("[batchslo_fsm] grow failed for %s: %v", gpu, err)
			continue
		} else {
			s.grow_blk = true
			if s.legacy {
				return
			}
		}
	}
	if lastErr != nil {
		log.Printf("[batchslo_fsm] no grow request succeeded")
	}
}

func (s *BatchSLOSimulator) Simulate(ctx context.Context) {
	s.ea_is_up = false
	sctx, span := EA.Tracer.Start(ctx, "simulate", trace.WithNewRoot())
	defer span.End()

	work_done, _ := EA.Meter.Float64Counter("work_done")
	total_cost, _ := EA.Meter.Float64Counter("total_cost", metric.WithUnit("$"))
	csg, errg := EA.Meter.Int64ObservableGauge(
		"cluster_size",
		metric.WithDescription("Number of nodes in cluster"),
	)
	if errg != nil {
		log.Fatal(errg)
	}

	_, errcb := EA.Meter.RegisterCallback(
		func(ctx context.Context, obs metric.Observer) error {
			obs.ObserveInt64(csg, int64(len(s.cluster.nodes)))
			return nil
		},
		csg,
	)
	if errcb != nil {
		log.Fatal(errcb)
	}

	go func(ctx context.Context) {
		sc := trace.SpanContextFromContext(ctx)
		log.Printf("trace=%s span=%s remote=%v valid=%v", sc.TraceID(), sc.SpanID(), sc.IsRemote(), sc.IsValid())
		url := "http://localhost:8080/events"
		backoff := 100 * time.Millisecond
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if err := s.listenEvents(ctx, url); err != nil {
				log.Printf("listener error: %v", err)
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
		}
	}(sctx)
	for !s.ea_is_up {
	}
	for !s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
		s.mu.Lock()
		switch s.State {
		case BatchSLOStateIdle:
			// if so and so, then grow
			s.work2do = s.work2dof
			if !s.externalPolicy {
				s.clusterMustGrow(ctx)
			}
		case BatchSLOStateRunning:
			// Decrement work to do
			s.work2do = s.work2do - s.Current_work_per_time()
			// if so and so, then grow
			if !s.externalPolicy && len(s.cluster.nodes) < s.maxNodes && s.grow_blk == false && !s.reconfig.hasActive() {
				s.clusterMustGrow(ctx)
			}
		case BatchSLOStateDone:
			if len(s.cluster.nodes) != 0 {
				s.debugClusterSnapshotLocked("done_before_shrink")
			}
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			if len(s.cluster.nodes) != 0 {
				for k, _ := range s.cluster.nodes {
					log.Printf("[batchslo_fsm] shrinking node: %s", k)

					if _, err := s.eaapi.Shrink(ctx, k); err != nil {
						log.Fatalf("shrink failed: %v", err)
					}
				}
			}
		case BatchSLOStateDeadlined:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugClusterSnapshotLocked("deadlined_waiting_for_cluster_drain")
			}
			if len(s.cluster.nodes) == 0 {
				completed := s.completedWork()
				rate := 0.0
				if s.work2dof > 0 {
					rate = completed / s.work2dof
				}
				PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), completed, false, min(1.0, rate), map[string]any{
					"total_work_required": s.work2dof,
					"completed_fraction":  min(1.0, rate),
				})
				s.Stop()
			}
		case BatchSLOStateBankrupt:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugClusterSnapshotLocked("bankrupt_waiting_for_cluster_drain")
			}
			if len(s.cluster.nodes) == 0 {
				completed := s.completedWork()
				rate := 0.0
				if s.work2dof > 0 {
					rate = completed / s.work2dof
				}
				PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), completed, false, min(1.0, rate), map[string]any{
					"total_work_required": s.work2dof,
					"completed_fraction":  min(1.0, rate),
				})
				s.Stop()
			}
		case BatchSLOStateFinished:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugClusterSnapshotLocked("finished_waiting_for_cluster_drain")
			}
			if len(s.cluster.nodes) == 0 {
				completed := s.completedWork()
				PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), completed, true, 1.0, map[string]any{
					"total_work_required": s.work2dof,
					"completed_fraction":  1.0,
				})
				s.Stop()
			}
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		// Next State Logic
		// These events can be parsed from an app trace file
		// or can be in response to app state changes for an actively running app
		// Should react to shrink & grow events from the listener
		nextState := s.State
		switch s.State {
		case BatchSLOStateIdle:
			time.Sleep(time.Duration(s.start_time) * time.Second)
			nextState = BatchSLOStateRunning
		case BatchSLOStateRunning:
			if s.work2do <= 0 {
				nextState = BatchSLOStateDone
			}
			if s.deadline <= 0 {
				nextState = BatchSLOStateDone
			}
			if s.budget <= 0 {
				nextState = BatchSLOStateDone
			}
		case BatchSLOStateDone:
			if s.work2do <= 0 {
				nextState = BatchSLOStateFinished
			} else {
				nextState = BatchSLOStateFinished
				if s.deadline <= 0 {
					nextState = BatchSLOStateDeadlined
				}
				if s.budget <= 0 {
					nextState = BatchSLOStateBankrupt
				}
			}
		case BatchSLOStateBankrupt:
			nextState = BatchSLOStateBankrupt
		case BatchSLOStateDeadlined:
			nextState = BatchSLOStateDeadlined
		case BatchSLOStateFinished:
			nextState = BatchSLOStateFinished
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		if s.Tick%1 == 0 {
			log.Printf("In state %d with tick at %d and cluster size at %d\n", s.State, s.Tick, len(s.cluster.nodes))
		}

		spendPerInterval := s.Get_instantaneous_spend() * float64(s.Interval)
		log.Printf("[%s] TRACE | CurrClustTput:%.3f CurrClustSpend:%.3f", time.Now().Format("2006-01-02 15:04:05"), s.Current_work_per_time(), spendPerInterval)
		work_done.Add(ctx, s.Current_work_per_time()/s.work2dof)
		s.deadline -= s.Interval
		s.budget -= spendPerInterval
		total_cost.Add(ctx, spendPerInterval)
		s.reconfig.tick("completed")
		s.State = nextState
		s.mu.Unlock()
		time.Sleep(simTick)
		s.mu.Lock()
		s.Tick += s.Interval
		s.mu.Unlock()
		s.signalPolicyEvent()
	}
}

func (s *BatchSLOSimulator) Stop() {
	s.closeSim = true
}

func (s *BatchSLOSimulator) Remaining_budget() float64 {
	return s.budget
}

func (s *BatchSLOSimulator) Remaining_work() float64 {
	return s.work2do
}

func (s *BatchSLOSimulator) Remaining_time() int {
	return s.deadline
}

func (s *BatchSLOSimulator) SLO_penalty() float64 {
	return s.penalty
}

func (s *BatchSLOSimulator) Get_instantaneous_spend() float64 {
	resp, err := http.Get("http://127.0.0.1:8080/spend")
	if err != nil {
		log.Fatal(err)
	}
	defer resp.Body.Close()

	var val float64
	if err := json.NewDecoder(resp.Body).Decode(&val); err != nil {
		log.Fatal(err)
	}
	//fmt.Println("cost_per_time_now =", val)
	return val
}

func (s *BatchSLOSimulator) Current_work_per_time() float64 {
	if s.reconfig.hasActive() {
		return 0.0
	}
	return s.Committed_work_per_time()
}

func (s *BatchSLOSimulator) Committed_work_per_time() float64 {
	curr_cluster_tput := float64(0.0)
	for k, _ := range s.cluster.nodes {
		kmtype := strings.SplitN(k, "_", 2)[0]
		curr_cluster_tput += s.Get_machtype_work_per_time(kmtype)
	}
	return curr_cluster_tput
}

func (s *BatchSLOSimulator) PricingReconfigScale() float64 {
	return s.pricingReconfigScale
}

func (s *BatchSLOSimulator) NodePricingProtected(n EA.NodeSpec) bool {
	return s.reconfig.contains(n.NodeType)
}

// Profiling Results
// These can be read in from a CSV but for random, they are random.
func (s *BatchSLOSimulator) Profiled_marginal_util_availability(_ EA.NodeSpec, _ string) (float64, float64) {
	return s.rng.Float64() * 3, s.rng.Float64() * 3
}

// GROW: Cost of cluster(add machine) divided by cost of cluster(current).
// SHRINK: Cost of cluster(current) divided by cost of cluster(remove machine).
func (s *BatchSLOSimulator) Profiled_marginal_util_tput(n EA.NodeSpec, gs string) (float64, float64) {
	var machtype string
	if idx := strings.Index(n.NodeType, "_"); idx != -1 {
		machtype = n.NodeType[:idx]
	} else {
		machtype = n.NodeType
	}
	curr_cluster_tput := s.Committed_work_per_time()
	new_cluster_tput := curr_cluster_tput
	if gs == "GROW" {
		new_cluster_tput += s.Get_machtype_work_per_time(machtype)
	}
	if gs == "SHRINK" {
		new_cluster_tput = max(0.0, curr_cluster_tput-s.Get_machtype_work_per_time(machtype))
	}
	return curr_cluster_tput, new_cluster_tput
}

// Checkpointing Helpers

func (s *BatchSLOSimulator) Time_till_next_checkpoint(_ EA.NodeSpec) float64 {
	return 0
}

func (s *BatchSLOSimulator) Time_since_last_checkpoint(_ EA.NodeSpec) float64 {
	return 0
}

// Redundancy Helpers

// If true, we have enough replicas that a scale-up/scale-down has no immediate effect on our end-to-end metrics
func (s *BatchSLOSimulator) In_redundant_buffer_zone(_ EA.NodeSpec) bool {
	return false
}

// General Helpers

func (s *BatchSLOSimulator) Cold_start_time(_ EA.NodeSpec) float64 {
	return 2
}

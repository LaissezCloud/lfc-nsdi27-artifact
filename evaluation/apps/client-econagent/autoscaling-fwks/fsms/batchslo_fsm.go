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
	"sync/atomic"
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
	ea_is_up   atomic.Bool
	legacy     bool
	grow_blk   bool
	pendingN   int // nodes requested and not yet granted (grow_blk: more than none)
	// growIntentTick: see releasePendingGrows.
	growIntentTick int
	// nextGrowCheck: earliest tick at which a grow or move is evaluated again
	// after an evaluation that requested nothing (see clusterMustGrow).
	nextGrowCheck int
	// swapFrom/swapTo: a pending move between types. swapTo is the type
	// requested; swapFrom is the held node released when it arrives.
	swapFrom string
	swapTo   string
	// lastGrowKey / avoidGrow: see FTTrainSimulator (requests refused or lost
	// are passed over for growAvoidTicks).
	lastGrowKey string
	avoidGrow   map[string]int
	eaapi       *EAClient
	drain       drainSet // nodes asked to release once finished

	work2dof             float64
	work2do              float64
	deadline             int     // in Ticks
	deadline0            int     // initial deadline, for the static (on-demand) limit
	penalty              float64 // in cost per work
	budget               float64
	initialBudget        float64
	ledger               spendLedger // hard budget limit (budgetlimit.go)
	missPenaltyCoeff     float64
	runtimeReconfigScale float64
	pricingReconfigScale float64
	reconfig             runtimeReconfigTracker
	rng                  *rand.Rand
	maxNodes             int
	lastRent             float64 // rent charged in the last tick (urgentBid's budget cap)
	planned              plannedPrices
	paused               pauseMemo
	tier                 tierPolicy // fcfs-spot only: the tier this tenant chose (tier.go)
	tierRate             float64    // work per tick of the configuration the tier was chosen for
	accepted             acceptedRents
}

// defaultBatchMissPenaltyCoeff is m in v = p + m * B_rem / W_rem (ratebid.go).
// 1.0 with p = 0: a unit of work is worth exactly the remaining budget per
// unit of remaining work -- budget and miss penalty are one concept.
const defaultBatchMissPenaltyCoeff = 1.0

// batchWorkTotal is the per-instance total work (BATCH_APP_WORK_TOTAL).
func batchWorkTotal() float64 {
	// Default W = 400 work-units (~one genome at 1 tick = 6 s); the 80-tick
	// checkpoint-restart is ~17% of the job.
	raw := os.Getenv("BATCH_APP_WORK_TOTAL")
	if raw == "" {
		return 400.0
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || parsed <= 0 {
		log.Printf("[batchslo_fsm] invalid BATCH_APP_WORK_TOTAL=%q; using default 400", raw)
		return 400.0
	}
	return parsed
}

// batchMaxNodes is the per-instance node cap: BATCH_APP_MAX_NODES, default 4.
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

// Work per tick per node, relative to H100. Parabricks-class genomics is
// embarrassingly parallel per sample, so throughput is linear in nodes.
// A100 = 0.6 (MLPerf-class Hopper/Ampere ratio),
// L4/A10 = 0.25 (Parabricks AWS guide: fq2bam 2x slower).
var per_interval_utility = map[string]float64{
	"H100": 1.0,
	"A100": 0.6,
	"A10":  0.25,
	"L4":   0.25,
}

func (s *BatchSLOSimulator) Get_machtype_work_per_time(machtype string) float64 {
	return per_interval_utility[machtype]
}

func (s *BatchSLOSimulator) projectedWorkPerTime(n EA.NodeSpec, gs string) float64 {
	current := s.Committed_work_per_time()
	machtype := n.NodeType
	if idx := strings.Index(n.NodeType, "_"); idx != -1 {
		machtype = n.NodeType[:idx]
	}

	switch gs {
	case "GROW":
		return s.rateWith(machtype, "")
	case "SHRINK":
		return s.rateWith("", machtype)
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

// Value_per_work is the tenant's value of one unit of remaining work, derived
// from the budget it was given: v = p + m * B_rem / W_rem (defaults p = 0,
// m = 1). Budget and miss penalty are one concept -- the budget IS what
// finishing the task is worth. See ratebid.go.
func (s *BatchSLOSimulator) Value_per_work() float64 {
	return budgetValuePerWork(s.penalty, s.missPenaltyCoeff, s.budget, s.work2do)
}

// Useful_rate is the work per tick node n contributes toward finishing by the
// deadline (GROW), or the shortfall per tick its loss would open (SHRINK), per
// tick of the time the node is held and net of what reconfiguration wastes.
// Batch is a checkpoint-restart pipeline: the WHOLE cluster stalls for
// Cold_start_time ticks whenever a node is added (Current_work_per_time is 0
// while any node reconfigures), so growing wastes C x (committed rate) of the
// other nodes' work on top of the new node's own idle cold start, and giving a
// needed node up costs the same stall again when it has to be recovered.
// Zero when the node closes no gap (do not buy it) or opens none (let it go).
func (s *BatchSLOSimulator) Useful_rate(n EA.NodeSpec, gs string) float64 {
	horizon := float64(max(s.Remaining_time(), 1))
	committed := s.Committed_work_per_time()
	if s.Get_machtype_work_per_time(machTypeOf(n.NodeType)) <= 0 {
		return 0.0
	}
	cold := s.Cold_start_time(n) * s.PricingReconfigScale()
	switch gs {
	case "GROW":
		// A node requested to replace a held one (a move between types) is
		// valued without the node it replaces.
		drop := ""
		if s.swapFrom != "" && machTypeOf(n.NodeType) == s.swapTo {
			drop = s.swapFrom
			committed = s.rateWith("", drop)
		}
		nodeRate := s.rateWith(n.NodeType, drop) - committed
		if nodeRate <= 0 {
			return 0.0
		}
		return s.usefulGrowAt(nodeRate, cold, committed)
	case "SHRINK":
		opened := s.utilityGapForWorkRate(s.rateWith("", n.NodeType)) - s.utilityGapForWorkRate(committed)
		if opened <= 0 {
			return 0.0
		}
		hold := horizon
		if committed > 0 {
			hold = min(horizon, s.Remaining_work()/committed)
		}
		return (opened + cold*committed) / max(hold, 1.0)
	}
	return 0.0
}

// usefulGrowAt is Useful_rate(GROW) for a node of rate nodeRate added to a
// pipeline that commits `committed` work per tick.
func (s *BatchSLOSimulator) usefulGrowAt(nodeRate, cold, committed float64) float64 {
	horizon := float64(max(s.Remaining_time(), 1))
	gap := s.utilityGapForWorkRate(committed)
	closed := min(gap, nodeRate*max(0.0, horizon-cold)) // work the node can still close
	if closed <= 0 {
		return 0.0
	}
	hold := cold + closed/nodeRate // ticks held to close that much
	return max(0.0, closed-cold*committed) / hold
}

// Urgency is the time the remaining work needs at the committed rate (or,
// holding nothing, after a cold start on an H100) over the time left to the
// deadline (rule 2, deadline.go).
func (s *BatchSLOSimulator) Urgency() float64 {
	best := 0.0
	for _, r := range per_interval_utility {
		best = max(best, r)
	}
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	return urgencyOf(timeNeeded(s.work2do, s.Committed_work_per_time(), cold, best), float64(s.deadline))
}

// urgencyAfterLoss is the urgency batch would have after giving up a node and
// getting it back: the restart comes on top of the remaining work.
func (s *BatchSLOSimulator) urgencyAfterLoss() float64 {
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	rate := s.Committed_work_per_time()
	if rate <= 0 || s.work2do <= 0 {
		return s.Urgency()
	}
	return urgencyOf(cold+s.work2do/rate, float64(s.deadline))
}

// KeepAccepted reports whether held node n is within the rent the plan
// accepted for it (acceptedRents).
func (s *BatchSLOSimulator) KeepAccepted(n EA.NodeSpec, rent float64) bool {
	return s.accepted.keep(n.NodeType, rent, s.planned.get(n.NodeType))
}

// NotePause records a rule-3 release: the SHRINK ask is below the rent and
// batch is ahead, so the EA will give the node up (pauseMemo).
func (s *BatchSLOSimulator) NotePause(n EA.NodeSpec, ask, rent float64) {
	if ask < rent && s.CanPauseAt(rent) {
		s.paused.note(n.NodeType, rent)
	}
}

// CanPause reports whether batch is far enough ahead to give up a node and
// still finish after a restart (rule 3, deadline.go).
func (s *BatchSLOSimulator) CanPause() bool {
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	return canPause(s.work2do, float64(s.deadline), cold, s.Committed_work_per_time())
}

// CanPauseAt is CanPause for giving up a node at rent: batch must also be able
// to pay that rent for the rest of the job (canReturn, deadline.go).
func (s *BatchSLOSimulator) CanPauseAt(rent float64) bool {
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	return s.CanPause() && canReturn(rent, s.Remaining_budget(), s.work2do, float64(s.deadline), s.Committed_work_per_time(), cold)
}

// UrgentBid is the order price for node n before any hold rule: the value of
// what n contributes, scaled by urgency, capped by what the remaining budget
// pays per tick (rule 2, deadline.go).
func (s *BatchSLOSimulator) UrgentBid(n EA.NodeSpec, gs string) float64 {
	value := s.Value_per_work() * s.Useful_rate(n, gs)
	committed := s.lastRent
	hold := s.Hold_ticks(n)
	if gs == "SHRINK" {
		committed = 0
		hold = planHoldTicks(s.work2do, s.Committed_work_per_time(), s.deadline)
	}
	u := s.Urgency()
	if gs == "SHRINK" && growFastest() {
		u = s.urgencyAfterLoss()
	}
	bid := urgentPrice(value, u, budgetRate(s.budget, hold, committed))
	if gs == "GROW" && s.grow_blk {
		bid = s.planned.floor(n.NodeType, bid)
	}
	return bid
}

// Static_limit is the per-tick price the tenant commits to up front -- from
// its initial budget and total work, with an empty cluster -- and never
// re-evaluates: the on-demand-style buy limit (spot buys at a fraction of it).
// Identical to the first GROW bid of the price-aware policy; the service
// classes differ only in whether and when they sell. See cmd/batch-app.
func (s *BatchSLOSimulator) Static_limit(n EA.NodeSpec) float64 {
	nodeRate := s.Get_machtype_work_per_time(machTypeOf(n.NodeType))
	if nodeRate <= 0 {
		return 0.0
	}
	cold := s.Cold_start_time(n) * s.PricingReconfigScale()
	closed := min(s.work2dof, nodeRate*max(0.0, float64(s.deadline0)-cold))
	if closed <= 0 {
		return 0.0
	}
	v := budgetValuePerWork(s.penalty, s.missPenaltyCoeff, s.initialBudget, s.work2dof)
	return v * closed / (cold + closed/nodeRate)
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
	// Comparable budget (paper: 1.3 x the solo on-demand cost). The
	// on-demand list is cluster.json's H100 price, 1.43 per node per tick (what
	// FCFS charges; LFC's operator opens at 1.0 and floors at 0.5 because tenants
	// bid the price up); finishing W on one H100 alone takes the 80-tick cold
	// start + 400 ticks, so 1.3 * 1.43 * (80 + 400) = 892. Fixed, not
	// randomized, so tenants are comparable. Override: BATCH_APP_BUDGET.
	// See harness/scripts/eval/demand_model.py.
	initialBudget := bidEnvFloat("BATCH_APP_BUDGET", 892.0)
	// Deadline = slack(1.5) x solo time INCLUDING the cold start charged before
	// the first node is productive: 1.5 * (80 + 400) = 720 ticks, so the job is
	// "satisfiable alone on the full cluster" (paper). Override: BATCH_APP_DEADLINE.
	deadline := bidEnvInt("BATCH_APP_DEADLINE", 720)
	return &BatchSLOSimulator{
		start_time: r.Intn(5),
		Interval:   interval,
		Tick:       0,                 // every simulation loop, Tick += Interval
		State:      BatchSLOStateIdle, // initial state
		closeSim:   false,
		cluster:    Cluster{nodes: make(map[string]NodeInfo)},
		eaapi:      NewEAClient("http://localhost:8080"),
		legacy:     _legacy,
		work2dof:   batchWorkTotal(),
		deadline:   deadline,
		deadline0:  deadline,
		// p in v = p + m * B_rem / W_rem: 0 -- the value of work comes from the
		// budget alone (ratebid.go). Override: BATCH_APP_SLO_PENALTY.
		penalty:              bidEnvFloat("BATCH_APP_SLO_PENALTY", 0.0),
		budget:               initialBudget,
		initialBudget:        initialBudget,
		missPenaltyCoeff:     batchMissPenaltyCoeff(),
		runtimeReconfigScale: runtimeReconfigScale(),
		pricingReconfigScale: pricingReconfigScale(),
		reconfig:             newRuntimeReconfigTracker(),
		rng:                  r,
		maxNodes:             batchMaxNodes(),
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
		s.ea_is_up.Load(),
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
		s.ea_is_up.Store(false)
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
			s.ea_is_up.Store(true)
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
					s.granted()
					s.completeSwap(ctx, e.Instrument)
					s.reconfig.start(
						e.Instrument,
						scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: e.Instrument}), s.runtimeReconfigScale),
						"node_added",
					)
					fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
					s.debugClusterSnapshotLocked("node_added")
				case "grow.rejected":
					// Refused by the market (FCFS: limit below the posted price):
					// no longer pending, so the tenant may ask again.
					s.granted()
					s.swapFrom, s.swapTo = "", ""
					s.avoidLastGrow()
					log.Printf("[batchslo_fsm] grow refused for %s", e.Instrument)
				case "node.removed":
					s.reconfig.end(e.Instrument, "node_removed")
					s.nextGrowCheck = 0 // re-plan at once after losing a node
					if info, ok := s.cluster.nodes[e.Instrument]; ok {
						if info.Span != nil {
							info.Span.End()
						}
						delete(s.cluster.nodes, e.Instrument)
						s.accepted.forget(e.Instrument)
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

// batchRecheckTicks spaces out grow/move evaluations that requested nothing,
// so an idle tenant does not query every book every tick.
const batchRecheckTicks = 10

// batchOptions lists what batch could do now (rule 1, deadline.go): stay, add
// one node of a compatible type present in the cluster (below its node cap),
// or -- when `replace` names a held node -- swap that node for another node of
// any compatible type, its own type included: the operator may price nodes of
// one type differently (paper, Design, InfraMaps: per-resource floor prices, e.g.
// by a row's power headroom), and an Anywhere request is filled by the cheapest
// free node of the type. Any change stalls the whole job for Cold_start_time
// ticks (rateCold 0).
func (s *BatchSLOSimulator) batchOptions(ctx context.Context, replace string) []planOption {
	held := sortedKeys(s.cluster.nodes)
	rent := heldRent(ctx, s.eaapi, held)
	committed := s.Committed_work_per_time()
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	// staying: the whole job stalls until a running reconfiguration ends
	opts := []planOption{{stay: true, cold: float64(s.reconfig.remaining()), rate: committed, spendRate: rent, available: true, priced: true}}
	baseRent := rent
	if replace != "" {
		if b, err := readBook(ctx, s.eaapi, replace, "", ""); err == nil {
			baseRent -= holdPrice(b)
		}
	} else if len(held) >= s.maxNodes {
		return opts
	}
	for _, t := range sortedTypes(per_interval_utility) {
		book, err := readBook(ctx, s.eaapi, t, "Anywhere", "")
		if err != nil {
			continue // no such type in this cluster
		}
		spec := EA.NodeSpec{NodeType: t, Locality: "Anywhere"}
		price, avail, priced := optionPrice(book, s.UrgentBid(spec, "GROW"))
		if s.paused.blocks(t, price, s.Urgency()) {
			continue // paused under rule 3 at this price
		}
		r := s.rateWith(t, replace)
		opts = append(opts, planOption{
			spec: spec, price: price, cold: cold, rate: r,
			spendRate: max(0.0, baseRent) + price, available: avail, priced: priced,
			free: book.BestAsk > 0, posted: book.Posted > 0,
		})
	}
	return opts
}

// planAdd is rule 1 for adding a node (clusterMustGrow): the chosen option,
// or, when that is a node held by others at a price nobody shows, the best
// node that can be had now if any does work.
func (s *BatchSLOSimulator) planAdd(ctx context.Context, queued ...string) ([]planOption, int) {
	opts := s.batchOptions(ctx, "")
	for _, q := range queued {
		opts = markQueued(opts, q)
	}
	i := chooseGrowth(opts, s.work2do, float64(max(s.deadline, 0)), s.budget, s.avoidGrow)
	if i >= 0 && !opts[i].stay && !opts[i].priced {
		// The node it needs is held by others at a price nobody shows. Do not
		// idle while bidding for it: take the best node that can be had now
		// (if any does work); considerMove then asks for the needed type as
		// a replacement, keeping this node until it arrives.
		now := []planOption{opts[0]}
		idx := []int{0}
		for j, o := range opts[1:] {
			if o.priced {
				now, idx = append(now, o), append(idx, j+1)
			}
		}
		if k := choosePlan(now, s.work2do, float64(max(s.deadline, 0)), s.budget, s.avoidGrow); k > 0 && now[k].workWithin(float64(max(s.deadline, 0)), s.budget) > 0 {
			i = idx[k]
		}
	}
	return opts, i
}

// stillWanted reports whether rule 1 would make the pending request again
// now: the same add, or the same move for the same held node. A request it
// would no longer make (its value fell, a better option appeared) is not kept
// waiting for ever.
func (s *BatchSLOSimulator) stillWanted(ctx context.Context) bool {
	var opts []planOption
	i := -1
	if s.swapFrom != "" {
		if _, held := s.cluster.nodes[s.swapFrom]; !held {
			return false
		}
		opts = s.batchOptions(ctx, s.swapFrom)
		i = choosePlan(markQueued(opts, s.lastGrowKey), s.work2do, float64(max(s.deadline, 0)), s.budget, nil)
	} else {
		if len(s.cluster.nodes) >= s.maxNodes {
			return false
		}
		opts, i = s.planAdd(ctx, s.lastGrowKey)
	}
	return i >= 0 && !opts[i].stay && specKey(opts[i].spec) == s.lastGrowKey
}

// clusterMustGrow adds one node when, by rule 1, that beats staying: the
// cheapest option that still meets the deadline, else the one that gets the
// most work done (deadline.go). Batch runs on any compatible type (paper:
// "Batch tenants run on any compatible node").
func (s *BatchSLOSimulator) clusterMustGrow(ctx context.Context) {
	if s.Tick < s.nextGrowCheck {
		return
	}
	if s.avoidGrow == nil {
		s.avoidGrow = map[string]int{}
	}
	pruneAvoid(s.avoidGrow, s.Tick)
	opts, i := s.planAdd(ctx)
	if i < 0 || opts[i].stay {
		s.nextGrowCheck = s.Tick + batchRecheckTicks
		return
	}
	c := opts[i]
	s.lastGrowKey = specKey(c.spec)
	log.Printf("[batchslo_fsm] app=batch-app_%s tick=%d grow pick=%s finish=%.0f/%d spend_rate=%.3f (of %d options)",
		os.Getenv("LFC_APP_IDX"), s.Tick, c.spec.NodeType, c.finishTicks(s.work2do), s.deadline, c.spendRate, len(opts))
	s.planned.reset()
	s.planned.set(c.spec.NodeType, c.price)
	s.tierRate = max(s.tierRate, c.rate)
	s.tier.beforeGrow(ctx, s.eaapi, "batch-app_"+os.Getenv("LFC_APP_IDX"), s.Tick, c.spec.NodeType,
		s.work2do, float64(max(s.deadline, 0)), s.Cold_start_time(EA.NodeSpec{})*s.PricingReconfigScale(), s.tierRate)
	if _, err := s.eaapi.Grow(ctx, c.spec.NodeType, c.spec.Locality, c.spec.RelTo); err != nil {
		log.Printf("[batchslo_fsm] grow failed for %s: %v", c.spec.NodeType, err)
		return
	}
	s.grow_blk, s.pendingN = true, 1
	s.growIntentTick = s.Tick
	for range s.extraNodes(c) {
		if _, err := s.eaapi.Grow(ctx, c.spec.NodeType, c.spec.Locality, c.spec.RelTo); err != nil {
			log.Printf("[batchslo_fsm] grow failed for %s: %v", c.spec.NodeType, err)
			return
		}
		s.pendingN++
	}
}

// considerMove replaces a held node by one of another type when rule 1 prefers
// the swap to staying: it trades down to a cheaper type when it can still
// finish, and back up when staying would miss the deadline. The held node is
// released when the replacement arrives (node.added), so the tenant is never
// left without it while the request waits.
func (s *BatchSLOSimulator) considerMove(ctx context.Context) {
	if s.Tick < s.nextGrowCheck || s.swapFrom != "" || len(s.cluster.nodes) == 0 {
		return
	}
	s.nextGrowCheck = s.Tick + batchRecheckTicks
	for _, x := range sortedKeys(s.cluster.nodes) {
		opts := s.batchOptions(ctx, x)
		i := choosePlan(opts, s.work2do, float64(max(s.deadline, 0)), s.budget, s.avoidGrow)
		if i < 0 || opts[i].stay {
			continue
		}
		c := opts[i]
		log.Printf("[batchslo_fsm] app=batch-app_%s tick=%d move %s -> %s (stay: finish %.0f spend_rate %.3f; move: finish %.0f spend_rate %.3f; deadline %d)",
			os.Getenv("LFC_APP_IDX"), s.Tick, x, c.spec.NodeType, opts[0].finishTicks(s.work2do), opts[0].spendRate,
			c.finishTicks(s.work2do), c.spendRate, s.deadline)
		s.swapFrom, s.swapTo = x, c.spec.NodeType
		s.lastGrowKey = specKey(c.spec)
		s.planned.reset()
		s.planned.set(c.spec.NodeType, c.price)
		if _, err := s.eaapi.Grow(ctx, c.spec.NodeType, c.spec.Locality, c.spec.RelTo); err != nil {
			log.Printf("[batchslo_fsm] move grow failed for %s: %v", c.spec.NodeType, err)
			s.swapFrom, s.swapTo = "", ""
			return
		}
		s.grow_blk, s.pendingN = true, 1
		s.growIntentTick = s.Tick
		return
	}
}

// redirectWaitingGrow: a grow still waiting after its timeout is moved to a
// free node of another type when rule 1 prefers that (redirectWaiting).
func (s *BatchSLOSimulator) redirectWaitingGrow(ctx context.Context) {
	waiting := machTypeOf(strings.SplitN(s.lastGrowKey, "|", 2)[0])
	opts := s.batchOptions(ctx, "")
	i := redirectWaiting(opts, waiting, s.work2do, float64(max(s.deadline, 0)), s.budget)
	if i < 0 {
		return
	}
	c := opts[i]
	log.Printf("[batchslo_fsm] app=batch-app_%s tick=%d redirect waiting %s -> free %s finish=%.0f/%d spend_rate=%.3f",
		os.Getenv("LFC_APP_IDX"), s.Tick, waiting, c.spec.NodeType, c.finishTicks(s.work2do), s.deadline, c.spendRate)
	if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
		log.Printf("[batchslo_fsm] cancelling the waiting grow failed: %v", err)
		return
	}
	s.lastGrowKey = specKey(c.spec)
	s.planned.reset()
	s.planned.set(c.spec.NodeType, c.price)
	if _, err := s.eaapi.Grow(ctx, c.spec.NodeType, c.spec.Locality, c.spec.RelTo); err != nil {
		log.Printf("[batchslo_fsm] redirect grow failed for %s: %v", c.spec.NodeType, err)
		s.grow_blk, s.pendingN = false, 0
		return
	}
	s.grow_blk, s.pendingN = true, 1
	s.growIntentTick = s.Tick
}

// avoidLastGrow passes over the last requested type for growAvoidTicks after
// it was refused or lost. A request still waiting is not given up.
func (s *BatchSLOSimulator) avoidLastGrow() {
	if s.lastGrowKey == "" {
		return
	}
	if s.avoidGrow == nil {
		s.avoidGrow = map[string]int{}
	}
	s.avoidGrow[s.lastGrowKey] = s.Tick + growAvoidTicks
}

// completeSwap releases the node a move replaces once its replacement (a node
// of the requested type) has arrived. Caller holds s.mu.
func (s *BatchSLOSimulator) completeSwap(ctx context.Context, added string) {
	if s.swapFrom == "" || machTypeOf(added) != s.swapTo {
		return
	}
	from := s.swapFrom
	s.swapFrom, s.swapTo = "", ""
	if _, held := s.cluster.nodes[from]; held {
		log.Printf("[batchslo_fsm] move complete: releasing %s for %s", from, added)
		if _, err := s.eaapi.Shrink(ctx, from); err != nil {
			log.Printf("[batchslo_fsm] move release of %s failed: %v", from, err)
		}
	}
}

func (s *BatchSLOSimulator) Simulate(ctx context.Context) {
	s.ea_is_up.Store(false)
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
	if !waitForEAUp(sctx, &s.ea_is_up) {
		return
	}
	tickStart, started := waitForWorkloadStartAt(sctx, appStartDelay("BATCH", s.start_time))
	if !started {
		return
	}
	// One shared tick grid for every tenant of the run (see tickClock).
	clock := newTickClock(tickStart, simTickPeriod())
	for !s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
		s.mu.Lock()
		// fcfs-spot: a spot tenant that could no longer afford a preemption
		// becomes on-demand (tier.go); a no-op in every other arm.
		s.tier.check(ctx, s.eaapi, "batch-app_"+os.Getenv("LFC_APP_IDX"), s.Tick, "",
			s.work2do, float64(max(s.deadline, 0)), s.Cold_start_time(EA.NodeSpec{})*s.PricingReconfigScale(),
			max(s.Committed_work_per_time(), s.tierRate))
		switch s.State {
		case BatchSLOStateIdle:
			// if so and so, then grow
			s.work2do = s.work2dof
			s.clusterMustGrow(ctx)
		case BatchSLOStateRunning:
			if s.grow_blk && s.Tick-s.growIntentTick > pendingGrowTimeoutTicks {
				if open, err := s.eaapi.OpenBuys(ctx); err != nil {
					log.Printf("[batchslo_fsm] open-buys query failed: %v", err)
				} else if s.pendingN = releasePendingGrows(max(s.pendingN, 1), open); s.pendingN == 0 {
					log.Printf("[batchslo_fsm] pending grow timed out and the EA holds none; releasing")
					s.grow_blk = false
					s.swapFrom, s.swapTo = "", ""
					s.avoidLastGrow()
				} else if !s.stillWanted(ctx) {
					// Waiting, but rule 1 would not ask for it now: withdraw it.
					log.Printf("[batchslo_fsm] app=batch-app_%s tick=%d pending %s no longer wanted; withdrawing", os.Getenv("LFC_APP_IDX"), s.Tick, s.lastGrowKey)
					if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
						log.Printf("[batchslo_fsm] cancel failed: %v", err)
					} else {
						s.grow_blk, s.pendingN = false, 0
						s.swapFrom, s.swapTo = "", ""
					}
				} else if s.swapFrom == "" {
					// Still wanted, but waiting: take a free node of another
					// type if rule 1 prefers it (redirectWaiting).
					s.redirectWaitingGrow(ctx)
				}
				s.growIntentTick = s.Tick
			}
			// Decrement work to do
			s.work2do = s.work2do - s.Current_work_per_time()
			// if so and so, then grow
			if s.grow_blk == false && !s.reconfig.hasActive() {
				if len(s.cluster.nodes) < s.maxNodes {
					s.clusterMustGrow(ctx)
				}
				if !s.grow_blk {
					s.considerMove(ctx)
				}
			}
		case BatchSLOStateDone:
			if len(s.cluster.nodes) != 0 {
				s.debugClusterSnapshotLocked("done_before_shrink")
			}
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "batchslo_fsm", true)
		case BatchSLOStateDeadlined:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugClusterSnapshotLocked("deadlined_waiting_for_cluster_drain")
			}
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "batchslo_fsm", false) // a node that filled after Done
			if len(s.cluster.nodes) == 0 {
				completed := s.completedWork()
				rate := 0.0
				if s.work2dof > 0 {
					rate = completed / s.work2dof
				}
				PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), completed, false, min(1.0, rate), s.ledger.budgetDetails(map[string]any{
					"total_work_required": s.work2dof,
					"completed_fraction":  min(1.0, rate),
					"goal_attainment":     min(1.0, rate),
					"total_spend":         s.initialBudget - s.budget,
				}))
				s.Stop()
			}
		case BatchSLOStateBankrupt:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugClusterSnapshotLocked("bankrupt_waiting_for_cluster_drain")
			}
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "batchslo_fsm", false) // a node that filled after Done
			if len(s.cluster.nodes) == 0 {
				completed := s.completedWork()
				rate := 0.0
				if s.work2dof > 0 {
					rate = completed / s.work2dof
				}
				PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), completed, false, min(1.0, rate), s.ledger.budgetDetails(map[string]any{
					"total_work_required": s.work2dof,
					"completed_fraction":  min(1.0, rate),
					"goal_attainment":     min(1.0, rate),
					"total_spend":         s.initialBudget - s.budget,
				}))
				s.Stop()
			}
		case BatchSLOStateFinished:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugClusterSnapshotLocked("finished_waiting_for_cluster_drain")
			}
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "batchslo_fsm", false) // a node that filled after Done
			if len(s.cluster.nodes) == 0 {
				completed := s.completedWork()
				PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), completed, true, 1.0, s.ledger.budgetDetails(map[string]any{
					"goal_attainment":     1.0,
					"total_work_required": s.work2dof,
					"completed_fraction":  1.0,
					"total_spend":         s.initialBudget - s.budget,
				}))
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
		var paid float64
		paid, nextState = s.payTick(spendPerInterval, nextState)
		total_cost.Add(ctx, paid)
		s.reconfig.tick("completed")
		s.State = nextState
		s.eaapi.StepEA(ctx)
		s.mu.Unlock()
		clock.wait()
		s.Tick += s.Interval
	}
}

// payTick charges one tick against the budget (spendLedger) and returns what
// was paid and the state to move to: out of budget, batch stops in this tick
// (Done -> Bankrupt releases the nodes), so no unpaid tick is credited work.
func (s *BatchSLOSimulator) payTick(spend float64, next BatchSLOState) (float64, BatchSLOState) {
	s.ledger.noteDrain(s.Tick, len(s.cluster.nodes))
	paid := s.ledger.charge(spend, s.initialBudget, s.Tick, "batchslo_fsm")
	s.budget -= paid
	s.lastRent = spend
	if s.ledger.exhausted && (next == BatchSLOStateRunning || next == BatchSLOStateIdle) {
		next = BatchSLOStateDone
	}
	return paid, next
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
	for _, k := range sortedNodeNames(s.cluster.nodes) {
		kmtype := strings.SplitN(k, "_", 2)[0]
		curr_cluster_tput += s.Get_machtype_work_per_time(kmtype)
	}
	return batchThroughput(curr_cluster_tput, len(s.cluster.nodes))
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
		new_cluster_tput = s.rateWith(machtype, "")
	}
	if gs == "SHRINK" {
		new_cluster_tput = s.rateWith("", machtype)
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

// Cold_start_time is the checkpoint-restart cost of reconfiguring the batch
// pipeline: 8 min (Can't Be Late reports 4-12 min for Parabricks). At the
// emulator's 1 tick = 6 s that is 80 ticks.
func (s *BatchSLOSimulator) Cold_start_time(_ EA.NodeSpec) float64 {
	return 80
}

// Hold_ticks is how long batch plans to hold node n if it takes it at a posted
// price (FCFS arms): until its remaining work is done at its committed rate
// plus n, and no longer than its deadline.
func (s *BatchSLOSimulator) Hold_ticks(n EA.NodeSpec) int {
	return planHoldTicks(s.work2do, s.rateWith(n.NodeType, ""), s.deadline)
}

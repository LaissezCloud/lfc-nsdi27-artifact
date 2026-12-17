package fsms

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// trainMaxNodes is the per-instance node cap (SelectByBudget kMax):
// TRAIN_APP_MAX_NODES, default 4.
func trainMaxNodes() int {
	raw := os.Getenv("TRAIN_APP_MAX_NODES")
	if raw == "" {
		return 4
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 1 {
		log.Printf("[fttrain_fsm] invalid TRAIN_APP_MAX_NODES=%q; using default 4", raw)
		return 4
	}
	return parsed
}

// trainMaxTicks is the run horizon (TRAIN_APP_MAX_TICKS). Train is a control
// tenant in every figure, so it must stay in the market for the measured
// app's whole horizon: runners set this to the batch deadline plus a margin.
// Default 750 = 720 (batch deadline) + 30.
func trainMaxTicks() int {
	raw := os.Getenv("TRAIN_APP_MAX_TICKS")
	if raw == "" {
		return 750
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		log.Printf("[fttrain_fsm] invalid TRAIN_APP_MAX_TICKS=%q; using default 750", raw)
		return 750
	}
	return parsed
}

// trainRunToCompletion (TRAIN_APP_RUN_TO_COMPLETION=true): a job that misses its
// deadline (TRAIN_APP_MAX_TICKS) keeps running until its work is done, so that
// its completion time can be measured. Default: it stops at the deadline.
func trainRunToCompletion() bool {
	return os.Getenv("TRAIN_APP_RUN_TO_COMPLETION") == "true"
}

// trainOutbidNeighbor (TRAIN_APP_OUTBID_NEIGHBOR=true): a topology-aware job may
// also ask for an occupied node in the scale-up domain of a node it holds. Its
// bid raises the rent of the holder, who gives the node up if it is worth less
// to it. Default: it only asks for free nodes near its own.
func trainOutbidNeighbor() bool {
	return os.Getenv("TRAIN_APP_OUTBID_NEIGHBOR") == "true"
}

type FTTrainState int

const (
	FTTrainStateIdle FTTrainState = iota
	FTTrainStateRunning
	FTTrainStateCheckpointing
	FTTrainStateReconfiguring
	FTTrainStateDone
	FTTrainStateTimedOut
	FTTrainStateFinished
)

// growIntentTimeoutTicks bounds how long an unfilled grow request may keep
// grow_blk above zero. It is above the cold-start reconfiguration cost
// (~25 ticks), so a grow that will fill is not cancelled early.
const growIntentTimeoutTicks = 40

type FTTrainSimulator struct {
	lastRent float64 // rent charged in the last tick (UrgentBid's budget cap)
	planned  plannedPrices
	paused   pauseMemo
	accepted acceptedRents
	tier     tierPolicy // fcfs-spot only: the tier this tenant chose (tier.go)
	tierRate float64    // work per tick of its full data-parallel width (what it plans to run)

	mu         sync.RWMutex
	start_time int
	Interval   int
	Tick       int
	State      FTTrainState
	closeSim   bool
	cluster    Cluster
	ea_is_up   atomic.Bool
	grow_blk   int
	// growIntentTick is the tick at which the oldest outstanding grow request
	// was issued. See growIntentTimeoutTicks.
	growIntentTick        int
	shrk_blk              bool
	reconfigInProg        bool
	runtimeReconfigScale  float64
	pricingReconfigScale  float64
	reconfig              runtimeReconfigTracker
	deployedNodes         map[string]struct{}
	pendingIntegration    map[string]struct{}
	desiredTypeCounts     map[string]int
	checkpointDue         bool
	epochRestartRequested bool
	topologyAware         bool
	eaapi                 *EAClient
	drain                 drainSet // nodes asked to release once finished
	// types are the catalogued GPU types present in this cluster.
	types []string
	// nextGrowCheck: earliest tick for the next growth evaluation after one
	// that requested nothing (see planGrowth).
	nextGrowCheck int
	// nextMoveCheck: earliest tick for the next move evaluation (considerMove).
	// swapFrom/swapTo: a pending move: the held node to give up and the type
	// of its replacement, released when the replacement arrives.
	nextMoveCheck    int
	swapFrom, swapTo string
	// consolidation in progress (considerConsolidation): the stranded nodes
	// to give up, the stage (1 = probe requested, 2 = probe held and its
	// partner requested), the probe node, and the tick before which no new
	// probe is made after one found no free partner.
	consolGive     []string
	consolStage    int
	consolProbe    string
	consolNotUntil int
	// consecutive probes that found no free partner; each doubles the wait
	// before the next one (the released probe is the cheapest free node, so
	// the next Anywhere probe tends to buy the same node again).
	consolFailed int
	// lastGrowKey is the last requested (type, scope); avoidGrow holds requests
	// that went unfilled or were refused, until the tick they may be retried.
	lastGrowKey string
	avoidGrow   map[string]int
	// keptWaiting: grow requests still waiting at the last timeout, by type.
	// They are kept (queue place); the planner may add one request for a type
	// with nothing waiting (planGrowth).
	keptWaiting map[string]int

	workPepo      float64 // work to do per epoch
	work2do       float64 // work to do live
	totalWork     float64 // cumulative work completed across all epochs
	epochProgress float64
	budget        float64 // budget (per tick) live
	budgPepo      float64 // budget (per tick) per epoch
	epochs        int     // number of epochs to run for
	// epochsTotal is the epoch count the run STARTED with. epochs counts down,
	// so the original value is needed as the goal_attainment denominator.
	epochsTotal int
	chkpFreq    int // number of epochs to run for
	// targetTput is currently planner metadata only. To make it affect bids, we would
	// need a monetary penalty model for falling below target throughput.
	targetTput float64
	// sloWindowTicks is the per-epoch SLO window in ticks: the time train gets to
	// complete workPepo of work each epoch. Mirrors batch-app's `deadline` so the
	// bid can be expressed as an SLO-gap (opportunity cost) rather than a flat
	// time-to-finish value that ignores whether train is already over its target.
	sloWindowTicks int
	// sloPenalty is train's base value for being at/over its SLO (mirrors batch's
	// `penalty`). It is the value train assigns to a node when it is on track
	// (gap==0); the miss-penalty term on top of it is the opportunity cost of
	// falling short, so the bid rises as train's per-epoch SLO comes at risk.
	sloPenalty       float64
	missPenaltyCoeff float64
	initialBudget    float64
	ledger           spendLedger // hard run budget limit (budgetlimit.go, runBudget)
	stats            heldStats
	maxTicks         int     // run horizon in ticks (TRAIN_APP_MAX_TICKS)
	totalSpend       float64 // cumulative market spend across all epochs
	rng              *rand.Rand
}

// Per-node training throughput relative to H100. MLPerf Training reports an
// H100/A100 per-accelerator ratio of ~2.25x (2-3x for LLMs) -> A100 = 0.45;
// V100 = 0.2 (Sailor's mixed-cluster profiles).
var FTTrain_per_interval_tput = map[string]float64{
	"H100": 1.0,
	"A100": 0.45,
	"V100": 0.2,
}

var FTTrain_per_interval_cost = map[string]float64{
	"H100": 1.0,
	"A100": 1.0,
}

const (
	trainLocalityAnywhere   = "Anywhere"
	trainLocalityScaleOut   = "ScaleOut"
	trainLocalityScaleUp    = "ScaleUp"
	trainLocalitySameSocket = "SameSocket"
	trainLocalitySameNUMA   = "SameNUMA"
)

func (s *FTTrainSimulator) Get_machtype_work_per_time(machtype string) float64 {
	return FTTrain_per_interval_tput[machtype]
}

// trainAllowedTypes is the set of GPU types the training job can run on
// (TRAIN_APP_TYPES, comma-separated, e.g. "H100" for a job that needs H100
// memory/FP8). Unset: every profiled type. It describes the job, so it is the
// same in every arm.
func trainAllowedTypes() map[string]bool {
	return parseTypeList(os.Getenv("TRAIN_APP_TYPES"))
}

// parseTypeList turns "H100, A100" into a set; empty input gives nil (no limit).
func parseTypeList(raw string) map[string]bool {
	var out map[string]bool
	for _, t := range strings.Split(raw, ",") {
		if t = strings.TrimSpace(t); t != "" {
			if out == nil {
				out = map[string]bool{}
			}
			out[t] = true
		}
	}
	return out
}

func (s *FTTrainSimulator) availableCataloguedTypes(ctx context.Context) []string {
	available := make([]string, 0, len(FTTrain_per_interval_cost))
	allowed := trainAllowedTypes()
	for mach := range FTTrain_per_interval_cost {
		if allowed != nil && !allowed[mach] {
			log.Printf("[fttrain_fsm] skipping machine type %s: the job runs only on %s", mach, os.Getenv("TRAIN_APP_TYPES"))
			continue
		}
		if _, ok := FTTrain_per_interval_tput[mach]; !ok {
			log.Printf("[fttrain_fsm] skipping unprofiled machine type %s (missing throughput entry)", mach)
			continue
		}
		if _, err := s.eaapi.GetBooks(ctx, mach, "Anywhere", ""); err != nil {
			log.Printf("[fttrain_fsm] skipping unavailable machine type %s: %v", mach, err)
			continue
		}
		available = append(available, mach)
	}
	sort.Strings(available)
	return available
}

func (s *FTTrainSimulator) refreshDiscoveredCosts(ctx context.Context, machineTypes []string, checkpoint bool) {
	var machbook EA.OrderBook
	for _, mach := range machineTypes {
		machbookBytes, err := s.eaapi.GetBooks(ctx, mach, "Anywhere", "")
		if err != nil {
			log.Printf("[fttrain_fsm] GetBooks failed for %s: %v", mach, err)
			continue
		}
		if machbook, err = EA.ParseBook(machbookBytes); err != nil {
			log.Printf("[fttrain_fsm] ignoring malformed order book for %s: %v", mach, err)
			continue
		}
		if checkpoint {
			fmt.Printf("Got chkpt machbook: %v\n", machbook)
		} else {
			fmt.Printf("Got machbook: %v\n", machbook)
		}
		goingPrice := machbook.BestBid
		if goingPrice <= 0 { // no bid: the going price is the ask
			goingPrice = machbook.BestAsk
		}
		FTTrain_per_interval_cost[mach] = goingPrice
	}
}

func trainWorkPerEpoch(r *rand.Rand) float64 {
	// Per-epoch work: TRAIN_APP_WORK_PER_EPOCH, default 40.
	raw := os.Getenv("TRAIN_APP_WORK_PER_EPOCH")
	if raw == "" {
		return 40.0
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || parsed <= 0 {
		log.Printf("[fttrain_fsm] invalid TRAIN_APP_WORK_PER_EPOCH=%q; using default 40", raw)
		return 40.0
	}
	return parsed
}

// trainSLOWindowTicks is the per-epoch SLO window in ticks. Defaults to the
// ~200-tick shared horizon so a colocated pair of train instances each get the
// full window to complete workPepo. Env-overridable (TRAIN_APP_SLO_WINDOW_TICKS).
func trainSLOWindowTicks(_ *rand.Rand) int {
	// Per-epoch window = slack(1.5) x solo epoch time, where solo time INCLUDES
	// the 25-tick checkpoint/restart cold start charged before a new node is
	// productive: 1.5 * (25 + 40/1.0) = 98 ticks. (A 60-tick window could not
	// be met alone in the first epoch: 25 + 40 = 65 > 60.) Override:
	// TRAIN_APP_SLO_WINDOW_TICKS.
	raw := os.Getenv("TRAIN_APP_SLO_WINDOW_TICKS")
	if raw == "" {
		return 98
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		log.Printf("[fttrain_fsm] invalid TRAIN_APP_SLO_WINDOW_TICKS=%q; using default 98", raw)
		return 98
	}
	return parsed
}

// trainMissPenaltyCoeff scales the opportunity-cost (miss) term of the bid,
// mirroring batch-app's batchMissPenaltyCoeff. Default 1.0.
func trainMissPenaltyCoeff(_ *rand.Rand) float64 {
	// m = 1.0 in v = p + m * B_rem / W_rem (ratebid.go), the same as batch:
	// a unit of work is worth the remaining epoch budget per unit of
	// remaining epoch work.
	raw := os.Getenv("TRAIN_APP_MISS_PENALTY_COEFF")
	if raw == "" {
		return 1.0
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || parsed < 0 {
		log.Printf("[fttrain_fsm] invalid TRAIN_APP_MISS_PENALTY_COEFF=%q; using default 1.0", raw)
		return 1.0
	}
	return parsed
}

func NewFTTrainSimulator(interval int) *FTTrainSimulator {
	r := newDeterministicRand("train-app")
	return &FTTrainSimulator{
		start_time:            r.Intn(5),
		Interval:              interval,
		Tick:                  0,                // every simulation loop, Tick += Interval
		State:                 FTTrainStateIdle, // initial state
		closeSim:              false,
		cluster:               Cluster{nodes: make(map[string]NodeInfo)},
		grow_blk:              0,
		shrk_blk:              false,
		reconfigInProg:        false,
		runtimeReconfigScale:  runtimeReconfigScale(),
		pricingReconfigScale:  pricingReconfigScale(),
		reconfig:              newRuntimeReconfigTracker(),
		deployedNodes:         make(map[string]struct{}),
		pendingIntegration:    make(map[string]struct{}),
		desiredTypeCounts:     make(map[string]int),
		checkpointDue:         false,
		epochRestartRequested: false,
		topologyAware:         trainTopologyAware(),
		eaapi:                 NewEAClient("http://localhost:8080"),
		workPepo:              trainWorkPerEpoch(r),
		work2do:               float64(0.0),
		totalWork:             float64(0.0),
		epochProgress:         float64(0.0),
		budget:                float64(0.0),
		// Comparable per-epoch budget (paper: 1.3 x solo cost) at the
		// on-demand list of 1.43/node/tick (cluster.json H100): an epoch alone
		// on one H100 is 40 ticks plus the 25-tick cold start amortised over
		// the 20 epochs, 1.3 * 1.43 * (40 + 25/20) ~= 76.7. Override: TRAIN_APP_BUDGET.
		budgPepo:    bidEnvFloat("TRAIN_APP_BUDGET", 76.7),
		epochs:      20,
		epochsTotal: 20,
		chkpFreq:    1, // checkpoint every epoch
		targetTput:  float64(r.Intn(5)) + 3.0,
		// Per-epoch SLO window. The ~200-tick horizon is shared by both colocated
		// train instances; each must complete workPepo of work within its window.
		// Mirrors batch-app's `deadline = 100 + r.Intn(300)` structure.
		sloWindowTicks:   trainSLOWindowTicks(r),
		sloPenalty:       bidEnvFloat("TRAIN_APP_SLO_PENALTY", 0.0), // p = 0: value comes from the budget (ratebid.go)
		missPenaltyCoeff: trainMissPenaltyCoeff(r),
		initialBudget:    bidEnvFloat("TRAIN_APP_BUDGET", 76.7),
		maxTicks:         trainMaxTicks(),
		rng:              r,
	}
}

func (s *FTTrainSimulator) PrintInfo() {
	fmt.Printf("[FTTrainSimulator]\n"+
		"Start Time : %d\n"+
		"Interval      : %d\n"+
		"Tick          : %d\n"+
		"State         : %d\n"+
		"closeSim      : %t\n"+
		"ea_is_up      : %t\n"+
		"reconfigInProg: %t\n"+
		"runtimeReconfigScale: %f\n"+
		"pricingReconfigScale: %f\n"+
		"topologyAware : %t\n"+
		"workPepo      : %f\n"+
		"work2do       : %f\n"+
		"totalWork     : %f\n"+
		"epochProgress : %f\n"+
		"budget        : %f\n"+
		"budgPepo      : %f\n"+
		"epochs        : %d\n"+
		"chkpFreq      : %d\n"+
		"targetTput    : %f\n",
		s.start_time,
		s.Interval,
		s.Tick,
		s.State,
		s.closeSim,
		s.ea_is_up.Load(),
		s.reconfigInProg,
		s.runtimeReconfigScale,
		s.pricingReconfigScale,
		s.topologyAware,
		s.workPepo,
		s.work2do,
		s.totalWork,
		s.epochProgress,
		s.budget,
		s.budgPepo,
		s.epochs,
		s.chkpFreq,
		s.targetTput)
}

func (s *FTTrainSimulator) GetState() FTTrainState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.State
}

func trainLocalityStrength(locality string) int {
	switch locality {
	case trainLocalitySameNUMA:
		return 5
	case trainLocalitySameSocket:
		return 4
	case trainLocalityScaleUp:
		return 3
	case trainLocalityScaleOut:
		return 2
	default:
		return 1
	}
}

// trainLocalityMultiplier is what one node of a data-parallel group counts
// for, relative to its type's single-node rate, given its closest peer.
// Placed best, a node counts 1.0 (linear scaling). The penalties for worse placements are those of a
// communication-heavy job, set from published measurements (fixed before any topology scenario ran; sources and the
// reading of each number in topology/README.md):
//
//   - ScaleOut (peer in another scale-up domain of the same scale-out fabric):
//     0.71. Tiresias (Gu et al., NSDI 2019), Fig. 3: VGG19, four concurrent
//     8-GPU jobs on 4x P100 (NVLink) servers with 100 Gbps EDR InfiniBand;
//     placed at random over the servers it reaches ~0.71 of the throughput
//     it has consolidated (the most sensitive model in that figure; value read
//     off the bar chart, +-0.02). Same range: Themis (NSDI 2020) Table 1,
//     VGG16 on 4 P100 across 2 servers 80.4 vs 103.6 images/s = 0.78.
//   - ScaleUp (same scale-up domain, other socket): 1.5/1.6 = 0.9375, the
//     original ratio. No source measures this inside an NVLink/NVSwitch domain
//     (Gandiva's 0.60 for VGG16 across sockets is a PCIe-only P100 server
//     without such a domain); no cluster file used by the topology experiment
//     has two sockets in one scale-up domain.
//   - Anywhere (other scale-out group): no measurement found; it keeps the
//     original ratio to ScaleOut, 0.71 x 1.0/1.2 = 0.592.
//   - SameSocket, SameNUMA: 1.0 (best placement; a pair is never faster than
//     twice a single node).
func trainLocalityMultiplier(locality string) float64 {
	switch locality {
	case trainLocalitySameNUMA, trainLocalitySameSocket:
		return 1.0
	case trainLocalityScaleUp:
		return 1.5 / 1.6
	case trainLocalityScaleOut:
		return trainScaleOutMultiplier
	default:
		return trainScaleOutMultiplier * 1.0 / 1.2
	}
}

// trainScaleOutMultiplier: Tiresias (NSDI 2019) Fig. 3, VGG19, random vs
// consolidated placement, ~0.71 (see trainLocalityMultiplier); the default,
// for a scale-out network with RDMA (100 Gbps EDR InfiniBand).
// TRAIN_APP_SCALEOUT_FACTOR sets another measured network: 0.41 is Gandiva
// (Xiao et al., OSDI 2018) Fig. 2, ResNet-50 on 4 GPUs, one server vs one
// GPU in each of 4 servers over 40 Gbps without RDMA (~320 vs ~780 images/s,
// read off the bar chart). One value for the whole run: the physical law and
// the topology-aware tenant's belief use the same factor.
var trainScaleOutMultiplier = trainScaleOutFactor()

func trainScaleOutFactor() float64 {
	v := bidEnvFloat("TRAIN_APP_SCALEOUT_FACTOR", 0.71)
	if v <= 0 || v > 1 {
		log.Printf("[fttrain_fsm] invalid TRAIN_APP_SCALEOUT_FACTOR=%v; using 0.71", v)
		return 0.71
	}
	return v
}

// trainNodeRelation is the closest topology level two nodes share. Levels
// nest (a socket lies in a scale-up domain, which lies in a scale-out
// group), so a level counts only when every enclosing level matches too:
// cluster files number sockets and NUMA nodes locally (two nodes in different
// scale-out groups can both have numa 1).
func trainNodeRelation(a, b NodeInfo) string {
	if a.ScaleOutID != b.ScaleOutID {
		return trainLocalityAnywhere
	}
	if a.ScaleUpID != b.ScaleUpID {
		return trainLocalityScaleOut
	}
	if a.SocketID != b.SocketID {
		return trainLocalityScaleUp
	}
	if a.NumaID != b.NumaID {
		return trainLocalitySameSocket
	}
	return trainLocalitySameNUMA
}

func cloneNodeMap(nodes map[string]NodeInfo) map[string]NodeInfo {
	out := make(map[string]NodeInfo, len(nodes))
	for name, info := range nodes {
		out[name] = info
	}
	return out
}

func nextSyntheticIDs(nodes map[string]NodeInfo) (int, int, int, int) {
	scaleOut, scaleUp, socket, numa := 0, 0, 0, 0
	for _, info := range nodes {
		if info.ScaleOutID >= scaleOut {
			scaleOut = info.ScaleOutID + 1
		}
		if info.ScaleUpID >= scaleUp {
			scaleUp = info.ScaleUpID + 1
		}
		if info.SocketID >= socket {
			socket = info.SocketID + 1
		}
		if info.NumaID >= numa {
			numa = info.NumaID + 1
		}
	}
	return scaleOut, scaleUp, socket, numa
}

func synthesizeNodeInfo(nodes map[string]NodeInfo, locality, relTo string) NodeInfo {
	scaleOut, scaleUp, socket, numa := nextSyntheticIDs(nodes)
	ref, hasRef := nodes[relTo]
	switch locality {
	case trainLocalityScaleOut:
		if hasRef {
			return NodeInfo{
				ScaleOutID: ref.ScaleOutID,
				ScaleUpID:  scaleUp,
				SocketID:   socket,
				NumaID:     numa,
			}
		}
	case trainLocalityScaleUp:
		if hasRef {
			return NodeInfo{
				ScaleOutID: ref.ScaleOutID,
				ScaleUpID:  ref.ScaleUpID,
				SocketID:   socket,
				NumaID:     numa,
			}
		}
	case trainLocalitySameSocket:
		if hasRef {
			return NodeInfo{
				ScaleOutID: ref.ScaleOutID,
				ScaleUpID:  ref.ScaleUpID,
				SocketID:   ref.SocketID,
				NumaID:     numa,
			}
		}
	case trainLocalitySameNUMA:
		if hasRef {
			return ref
		}
	}
	return NodeInfo{
		ScaleOutID: scaleOut,
		ScaleUpID:  scaleUp,
		SocketID:   socket,
		NumaID:     numa,
	}
}

func nodeInfoSubset(all map[string]NodeInfo, names map[string]struct{}) map[string]NodeInfo {
	out := make(map[string]NodeInfo, len(names))
	for name := range names {
		if info, ok := all[name]; ok {
			out[name] = info
		}
	}
	return out
}

func (s *FTTrainSimulator) effectiveClusterThroughput(nodes map[string]NodeInfo) float64 {
	total := 0.0
	for _, name := range sortedNodeNames(nodes) {
		info := nodes[name]
		best := 1.0 // a single node runs at its type's rate
		if len(nodes) > 1 {
			best = 0.0 // in a group, a node counts for its closest peer's placement
		}
		for otherName, otherInfo := range nodes {
			if otherName == name {
				continue
			}
			if mult := trainLocalityMultiplier(trainNodeRelation(info, otherInfo)); mult > best {
				best = mult
			}
		}
		total += s.Get_machtype_work_per_time(nodeBaseType(name)) * best
	}
	return total
}

// dataParallelEfficiency models the synchronization cost of data-parallel
// training: eta(n) = 1 / (1 + 0.05 (n - 1)), i.e. ~5% per extra worker
// (Sailor's sync term). It is applied in clusterThroughputFromNodeMap so
// EVERY throughput evaluation -- live progress and the hypothetical grow /
// shrink projections used for bidding -- sees the same law, keeping valuation
// consistent with realized progress.
func dataParallelEfficiency(n int) float64 {
	if n <= 1 {
		return 1.0
	}
	return 1.0 / (1.0 + 0.05*float64(n-1))
}

// clusterThroughputFromNodeMap is the tenant's PLANNER model of a
// configuration: what it believes a set of nodes would deliver. A
// topology-aware tenant applies the locality law to the placement it knows --
// the scopes it requested each node at (synthesizeNodeInfo); a
// topology-oblivious tenant knows nothing about placement and counts every node
// at its type's rate. Bids, the planner and the SLO-gap estimates use this.
func (s *FTTrainSimulator) clusterThroughputFromNodeMap(nodes map[string]NodeInfo) float64 {
	eta := dataParallelEfficiency(len(nodes))
	if !s.topologyAware {
		total := 0.0
		for _, name := range sortedNodeNames(nodes) {
			total += s.Get_machtype_work_per_time(nodeBaseType(name))
		}
		return total * eta
	}
	return s.effectiveClusterThroughput(nodes) * eta
}

// physicalThroughput is what a set of held nodes ACTUALLY delivers: the same
// data-parallel and locality law, applied to where the nodes physically are
// (the cluster file the market is built from), whatever the tenant requested
// or knows. It does not depend on topologyAware: the topology toggle changes
// what the tenant knows and asks for, not the machine.
func (s *FTTrainSimulator) physicalThroughput(names map[string]struct{}) float64 {
	nodes := make(map[string]NodeInfo, len(names))
	topo := physicalTopology()
	for i, name := range sortedNodeSet(names) {
		info, ok := topo[name]
		if !ok {
			// placement unknown: count the node as sharing nothing with the others
			info = NodeInfo{ScaleOutID: -1 - i}
		}
		nodes[name] = info
	}
	return s.effectiveClusterThroughput(nodes) * dataParallelEfficiency(len(nodes))
}

func (s *FTTrainSimulator) currentCommittedNodeMap() map[string]NodeInfo {
	return cloneNodeMap(s.cluster.nodes)
}

func (s *FTTrainSimulator) currentDeployedNodeMap() map[string]NodeInfo {
	return nodeInfoSubset(s.cluster.nodes, s.deployedNodes)
}

func (s *FTTrainSimulator) hypotheticalGrowNodeMap(nodeType, locality, relTo string) map[string]NodeInfo {
	nodes := s.currentCommittedNodeMap()
	name := nodeType
	if _, exists := nodes[name]; exists {
		name = fmt.Sprintf("%s#__candidate__", nodeType)
	}
	nodes[name] = synthesizeNodeInfo(nodes, locality, relTo)
	return nodes
}

func (s *FTTrainSimulator) throughputWithHypotheticalGrow(nodeType, locality, relTo string) float64 {
	return s.clusterThroughputFromNodeMap(s.hypotheticalGrowNodeMap(nodeType, locality, relTo))
}

func (s *FTTrainSimulator) throughputWithHypotheticalShrink(nodeType string) float64 {
	nodes := s.currentCommittedNodeMap()
	delete(nodes, nodeType)
	return s.clusterThroughputFromNodeMap(nodes)
}

func (s *FTTrainSimulator) buildNodeInfoForEvent(locality, relTo string) NodeInfo {
	return synthesizeNodeInfo(s.cluster.nodes, locality, relTo)
}

// deployedWorkPerTime is the work per tick the integrated nodes produce:
// physical, not the planner's belief.
func (s *FTTrainSimulator) deployedWorkPerTime() float64 {
	held := make(map[string]struct{}, len(s.deployedNodes))
	for n := range s.deployedNodes {
		if _, ok := s.cluster.nodes[n]; ok {
			held[n] = struct{}{}
		}
	}
	return s.physicalThroughput(held)
}

func (s *FTTrainSimulator) Committed_work_per_time() float64 {
	return s.clusterThroughputFromNodeMap(s.currentCommittedNodeMap())
}

func (s *FTTrainSimulator) checkpointProgressWorkPerTime() float64 {
	return s.deployedWorkPerTime()
}

func (s *FTTrainSimulator) promoteCurrentClusterToDeployed(reason string) {
	s.deployedNodes = make(map[string]struct{}, len(s.cluster.nodes))
	for node := range s.cluster.nodes {
		s.deployedNodes[node] = struct{}{}
	}
	s.pendingIntegration = make(map[string]struct{})
	s.epochRestartRequested = false
	s.checkpointDue = false
	logAppTraceEvent("train_replan", "", reason)
	s.debugTrainStateLocked("promote_current_cluster")
}

// resumeWhileGrowSettles: in Reconfiguring with a grow still settling, the
// deployed nodes go back to Running (the fallback in the state transition).
// The checkpoint and the restart this pass handled are then done; clearing
// them stops Running from re-entering Checkpointing on the next tick.
func (s *FTTrainSimulator) resumeWhileGrowSettles() {
	if len(s.deployedNodes) == 0 || s.work2do <= 0 {
		return
	}
	s.epochRestartRequested = false
	s.checkpointDue = false
}

func (s *FTTrainSimulator) startTrainReconfig(machine, reason string) {
	s.pendingIntegration[machine] = struct{}{}
}

func (s *FTTrainSimulator) activatePendingIntegrations(reason string) {
	for machine := range s.pendingIntegration {
		if _, ok := s.cluster.nodes[machine]; !ok {
			delete(s.pendingIntegration, machine)
			continue
		}
		if s.reconfig.contains(machine) {
			continue
		}
		if s.integrateNode(machine, reason) {
			delete(s.pendingIntegration, machine)
		}
	}
}

// integrateNode starts a held node's reconfiguration for its scaled cold
// start. At LFC_RECONFIG_RUNTIME_SCALE=0 the cost is zero ticks: the node is
// productive at once (the tracker refuses a duration of 0).
func (s *FTTrainSimulator) integrateNode(machine, reason string) bool {
	ticks := scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: machine}), s.runtimeReconfigScale)
	if ticks <= 0 {
		if _, held := s.cluster.nodes[machine]; held {
			s.deployedNodes[machine] = struct{}{}
			logAppTraceEvent("reconfig_end", machine, reason+"_zero_cost")
		}
		return true
	}
	return s.reconfig.start(machine, ticks, reason)
}

func (s *FTTrainSimulator) handleActiveEpochNodeLoss(machine string) {
	if _, ok := s.deployedNodes[machine]; !ok {
		return
	}
	delete(s.deployedNodes, machine)
	if s.State != FTTrainStateRunning {
		return
	}
	if s.epochProgress > 0 {
		s.totalWork = max(0.0, s.totalWork-s.epochProgress)
	}
	s.epochProgress = 0
	s.work2do = s.workPepo
	s.epochRestartRequested = true
	s.checkpointDue = true
	logAppTraceEvent("train_replan", machine, "active_epoch_node_removed")
	s.debugTrainStateLocked("active_epoch_node_removed")
}

func sortedNodeSet(nodes map[string]struct{}) []string {
	snapshot := make([]string, 0, len(nodes))
	for node := range nodes {
		snapshot = append(snapshot, node)
	}
	sort.Strings(snapshot)
	return snapshot
}

func countNodeTypes(nodes map[string]NodeInfo) map[string]int {
	counts := make(map[string]int)
	for node := range nodes {
		counts[nodeBaseType(node)]++
	}
	return counts
}

func multisetCounts(items []string) map[string]int {
	counts := make(map[string]int)
	for _, item := range items {
		counts[item]++
	}
	return counts
}

func marketPriceFromBook(book EA.OrderBook) float64 {
	if book.BestAsk > 0 {
		return book.BestAsk
	}
	if book.BestBid > 0 {
		return book.BestBid
	}
	return 0.0
}

func growBookAskPrice(book EA.OrderBook) (float64, bool) {
	if book.BestAsk > 0 {
		return book.BestAsk, true
	}
	return 0.0, false
}

func (s *FTTrainSimulator) debugTrainStateLocked(reason string) {
	clusterNodes := make([]string, 0, len(s.cluster.nodes))
	for node := range s.cluster.nodes {
		clusterNodes = append(clusterNodes, node)
	}
	sort.Strings(clusterNodes)
	log.Printf("[fttrain_fsm state] reason=%s tick=%d state=%d cluster=%v deployed=%v pending=%v reconfig=%v grow_blk=%d shrk_blk=%t epochs=%d work2do=%.3f epochProgress=%.3f checkpointDue=%t restartRequested=%t",
		reason,
		s.Tick,
		s.State,
		clusterNodes,
		sortedNodeSet(s.deployedNodes),
		sortedNodeSet(s.pendingIntegration),
		s.reconfig.snapshot(),
		s.grow_blk,
		s.shrk_blk,
		s.epochs,
		s.work2do,
		s.epochProgress,
		s.checkpointDue,
		s.epochRestartRequested,
	)
}

func (s *FTTrainSimulator) PricingReconfigScale() float64 {
	return s.pricingReconfigScale
}

func (s *FTTrainSimulator) setDesiredTypeCounts(targClust []string) {
	s.desiredTypeCounts = multisetCounts(targClust)
}

func (s *FTTrainSimulator) desiredCountForType(machtype string) int {
	if s.desiredTypeCounts == nil {
		return 0
	}
	return s.desiredTypeCounts[machtype]
}

func (s *FTTrainSimulator) NodePricingProtected(n EA.NodeSpec) bool {
	if s.reconfig.contains(n.NodeType) {
		return true
	}
	if _, ok := s.pendingIntegration[n.NodeType]; ok {
		return true
	}
	if s.State == FTTrainStateCheckpointing || s.State == FTTrainStateReconfiguring {
		_, ok := s.cluster.nodes[n.NodeType]
		return ok
	}
	// Keep the surviving deployed set while recovering the next epoch.
	if s.epochRestartRequested || s.checkpointDue {
		_, ok := s.deployedNodes[n.NodeType]
		return ok
	}
	// A planned node is held at any price unless the run is far enough
	// ahead to give it up and pause (deadline rule 3, deadline.go).
	return s.plannedNode(n) && !s.CanPause()
}

// plannedNode: n's type is in the plan and the cluster holds no more of it
// than planned.
func (s *FTTrainSimulator) plannedNode(n EA.NodeSpec) bool {
	machtype := nodeBaseType(n.NodeType)
	if machtype == "" {
		return false
	}
	desiredCount := s.desiredCountForType(machtype)
	return desiredCount > 0 && countNodeTypes(s.cluster.nodes)[machtype] <= desiredCount
}

func (s *FTTrainSimulator) listenEvents(url string) error {
	req, _ := http.NewRequest("GET", url, nil)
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
					fmt.Printf("Adding Node %s with Locality: %s relative to %s\n", e.Instrument, e.Locality, e.RelativeTo)
					d := s.buildNodeInfoForEvent(e.Locality, e.RelativeTo)
					s.cluster.nodes[e.Instrument] = d
					s.grow_blk = s.grow_blk - 1
					if s.grow_blk < 0 {
						s.grow_blk = 0
					}
					s.growIntentTick = s.Tick
					if s.State == FTTrainStateRunning {
						s.startTrainReconfig(e.Instrument, "node_added")
					} else {
						s.integrateNode(e.Instrument, "node_added")
					}
					fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
					s.completeSwap(context.Background(), e.Instrument)
					s.advanceConsolidation(context.Background(), e.Instrument, e.Locality, e.RelativeTo)
					s.debugTrainStateLocked("node_added")
				case "grow.rejected":
					// Refused by the market (FCFS: limit below the posted price).
					s.grow_blk = max(s.grow_blk-1, 0)
					s.avoidLastGrow()
					log.Printf("[fttrain_fsm] grow refused for %s; grow_blk=%d", e.Instrument, s.grow_blk)
				case "node.removed":
					s.reconfig.end(e.Instrument, "node_removed")
					delete(s.pendingIntegration, e.Instrument)
					if _, ok := s.cluster.nodes[e.Instrument]; ok {
						s.handleActiveEpochNodeLoss(e.Instrument)
						delete(s.cluster.nodes, e.Instrument)
						s.accepted.forget(e.Instrument)
						s.shrk_blk = false
						fmt.Println("removed: ", e.Instrument)
						s.debugTrainStateLocked("node_removed")
					} else {
						log.Printf("[fttrain_fsm] ignoring duplicate remove for %s", e.Instrument)
						s.debugTrainStateLocked("node_removed_duplicate")
					}
				}
				s.mu.Unlock()
			}
		}
		buf.Reset()
	}
	return sc.Err()
}

type OrderBook struct {
	BestBid float64 `json:"BestBidPrice"`
	BestAsk float64 `json:"BestAskPrice"`
}

func (s *FTTrainSimulator) candidateGrowSpecs(nodeType string) []EA.NodeSpec {
	if !s.topologyAware || len(s.cluster.nodes) == 0 {
		return []EA.NodeSpec{{NodeType: nodeType, Locality: trainLocalityAnywhere, RelTo: ""}}
	}
	candidates := make([]EA.NodeSpec, 0, 1+(4*len(s.cluster.nodes)))
	candidates = append(candidates, EA.NodeSpec{NodeType: nodeType, Locality: trainLocalityAnywhere, RelTo: ""})
	seen := map[string]struct{}{trainLocalityAnywhere + "|": {}}
	refs := make([]string, 0, len(s.cluster.nodes))
	for node := range s.cluster.nodes {
		refs = append(refs, node)
	}
	sort.Strings(refs)
	localities := []string{trainLocalityScaleOut, trainLocalityScaleUp, trainLocalitySameSocket, trainLocalitySameNUMA}
	for _, relTo := range refs {
		for _, locality := range localities {
			key := locality + "|" + relTo
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			candidates = append(candidates, EA.NodeSpec{NodeType: nodeType, Locality: locality, RelTo: relTo})
		}
	}
	return candidates
}

// trainRecheckTicks spaces out growth evaluations that requested nothing.
const trainRecheckTicks = 10

// planGrowth is the shadow planner's growth step (paper, Evaluation, "Workloads":
// training tenants "derive throughput-aware bids from Sailor's
// dynamic-programming planner, which runs ... as a shadow planner to
// continuously recompute the best-priced cluster configuration"). It
// evaluates every node the tenant could add -- each catalogued type present in
// the cluster, at the root scope and, when topology-aware, at each scope
// relative to a held node of that type that shows a free node (paper, Design,
// "Price Discovery": a tenant may query ancestors of what it owns) -- values
// each by its marginal throughput toward the RUN's goal (Useful_rate, net of
// the new node's cold start), and requests the one with the lowest cost per
// unit of progress, one node per step, up to the node cap. It returns true
// while a grow request is pending. The planner does not shrink; release is
// the EA's retention test. Held nodes keep the pricing protection of the
// planner target (desiredTypeCounts).
func (s *FTTrainSimulator) planGrowth(ctx context.Context) bool {
	// A pending request blocks planning, except after a timeout that kept a
	// waiting request: then train may also ask for a compatible type with
	// nothing waiting, within its node cap.
	extra := false
	if s.grow_blk > 0 {
		if len(s.keptWaiting) == 0 || len(s.cluster.nodes)+s.grow_blk >= trainMaxNodes() {
			return true
		}
		extra = true
	} else {
		s.keptWaiting = nil
		s.desiredTypeCounts = countNodeTypes(s.cluster.nodes)
	}
	if len(s.cluster.nodes) >= trainMaxNodes() || (!extra && s.Tick < s.nextGrowCheck) {
		return s.grow_blk > 0
	}
	if s.avoidGrow == nil {
		s.avoidGrow = map[string]int{}
	}
	pruneAvoid(s.avoidGrow, s.Tick)
	// Rule 1 (deadline.go): stay, or add one node -- each catalogued type at
	// the root scope and, topology-aware, at each scope relative to a held node
	// that shows a free node -- whichever is cheapest among those that still
	// reach the run goal by the horizon within the remaining run budget, else
	// the one that gets the most work done. Deployed nodes keep training while
	// a new one integrates (rateCold = current rate); rates are the planner's
	// belief (topology-aware or not).
	held := sortedKeys(s.cluster.nodes)
	rent := heldRent(ctx, s.eaapi, held)
	committed := s.Committed_work_per_time()
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	opts := []planOption{{stay: true, rateCold: committed, rate: committed, spendRate: rent, available: true, priced: true}}
	for _, t := range s.types {
		if extra && s.keptWaiting[t] > 0 {
			continue // a request for this type is waiting; keep it, do not add one
		}
		for _, spec := range s.candidateGrowSpecs(t) {
			book, err := readBook(ctx, s.eaapi, spec.NodeType, spec.Locality, spec.RelTo)
			if err != nil {
				continue // no such scope for this type
			}
			if spec.Locality != trainLocalityAnywhere && book.BestAsk <= 0 &&
				!(trainOutbidNeighbor() && spec.Locality == trainLocalitySameSocket) {
				continue // the scope shows no free node: do not pin a request to it
			}
			price, avail, priced := optionPrice(book, s.UrgentBid(spec, "GROW"))
			if s.paused.blocks(spec.NodeType, price, s.Urgency()) {
				continue // paused under rule 3 at this price
			}
			opts = append(opts, planOption{
				spec: spec, price: price, rateCold: committed, cold: cold,
				rate:      s.throughputWithHypotheticalGrow(spec.NodeType, spec.Locality, spec.RelTo),
				spendRate: rent + price, available: avail, priced: priced, free: book.BestAsk > 0,
			})
		}
	}
	work, left := s.runRemainingWork(), float64(max(s.maxTicks-s.Tick, 0))
	i := chooseGrowth(opts, work, left, s.runBudget()-s.ledger.spent, s.avoidGrow)
	if i < 0 || opts[i].stay {
		if extra {
			s.keptWaiting = nil // nothing else worth asking for; keep waiting
			return true
		}
		s.nextGrowCheck = s.Tick + trainRecheckTicks
		return s.grow_blk > 0
	}
	c := opts[i]
	s.lastGrowKey = specKey(c.spec)
	if extra {
		s.keptWaiting = nil // one additional request per timeout
	}
	log.Printf("[fttrain_fsm] app=train-app_%s tick=%d grow pick=%s locality=%s relTo=%s finish=%.0f/%.0f rate=%.3f spend_rate=%.3f (of %d options)",
		os.Getenv("LFC_APP_IDX"), s.Tick, c.spec.NodeType, c.spec.Locality, c.spec.RelTo, c.finishTicks(work), left, c.rate, c.spendRate, len(opts))
	// fcfs-spot: the tier is chosen for the configuration train plans to run,
	// its full data-parallel width of this type (tier.go); a no-op elsewhere.
	full := trainMaxNodes()
	s.tierRate = max(s.tierRate, float64(full)*s.Get_machtype_work_per_time(machTypeOf(c.spec.NodeType))*dataParallelEfficiency(full))
	s.tier.beforeGrow(ctx, s.eaapi, "train-app_"+os.Getenv("LFC_APP_IDX"), s.Tick, machTypeOf(c.spec.NodeType),
		s.runRemainingWork()+s.epochProgress, left, cold, s.tierRate)
	if _, err := s.eaapi.Grow(ctx, c.spec.NodeType, c.spec.Locality, c.spec.RelTo); err != nil {
		log.Printf("[fttrain_fsm] grow failed for %s: %v", c.spec.NodeType, err)
		return false
	}
	if s.grow_blk == 0 {
		s.growIntentTick = s.Tick
		s.planned.reset()
	}
	s.planned.set(c.spec.NodeType, c.price)
	s.grow_blk++
	s.desiredTypeCounts[machTypeOf(c.spec.NodeType)]++
	return true
}

// avoidLastGrow passes over the last requested (type, scope) for
// growAvoidTicks: it went unfilled or was refused, so the next attempt asks
// for another compatible node if one is useful.
func (s *FTTrainSimulator) avoidLastGrow() {
	if s.lastGrowKey == "" {
		return
	}
	if s.avoidGrow == nil {
		s.avoidGrow = map[string]int{}
	}
	s.avoidGrow[s.lastGrowKey] = s.Tick + growAvoidTicks
}

// stayOption is keeping the held nodes as they are (rule 1, deadline.go).
func (s *FTTrainSimulator) stayOption(ctx context.Context) planOption {
	committed := s.Committed_work_per_time()
	return planOption{stay: true, rateCold: committed, rate: committed,
		spendRate: heldRent(ctx, s.eaapi, sortedKeys(s.cluster.nodes)), available: true, priced: true}
}

// altSetOption values an alternative set of nodes: the held nodes minus
// `give`, plus new nodes `take` (each placed as its spec asks, relative to the
// nodes kept or taken before it). Rent: the held nodes' books (heldRent,
// holdPrice) and each new node's price (optionPrice), as for batch.
// Throughput: the planner's law for the resulting set. Restart: releasing a
// deployed node restarts the epoch (handleActiveEpochNodeLoss), so the
// alternative does no work for the cold start plus the time to redo the
// epoch progress it discards. A move to a cheaper node changes only the rent;
// a consolidation also changes the throughput.
func (s *FTTrainSimulator) altSetOption(ctx context.Context, give []string, take []EA.NodeSpec) planOption {
	nodes := s.currentCommittedNodeMap()
	rent := heldRent(ctx, s.eaapi, sortedKeys(nodes))
	for _, g := range give {
		if b, err := readBook(ctx, s.eaapi, g, "", ""); err == nil {
			rent -= holdPrice(b)
		}
		delete(nodes, g)
	}
	rent = max(0.0, rent)
	o := planOption{available: true, priced: true}
	for _, spec := range take {
		book, err := readBook(ctx, s.eaapi, spec.NodeType, spec.Locality, spec.RelTo)
		if err != nil {
			return planOption{} // no such scope: not available
		}
		price, avail, priced := optionPrice(book, s.UrgentBid(spec, "GROW"))
		rent += price
		o.price += price
		o.available = o.available && avail
		o.priced = o.priced && priced
		name := spec.NodeType // named as hypotheticalGrowNodeMap names a candidate
		for k := 0; ; k++ {
			if _, exists := nodes[name]; !exists {
				break
			}
			// "<type>_..." so nodeBaseType finds the type.
			name = fmt.Sprintf("%s_candidate%d", spec.NodeType, k)
		}
		nodes[name] = synthesizeNodeInfo(nodes, spec.Locality, spec.RelTo)
	}
	if len(take) == 1 {
		o.spec = take[0]
	}
	o.rate = s.clusterThroughputFromNodeMap(nodes)
	o.spendRate = rent
	o.cold = s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	if committed := s.Committed_work_per_time(); committed > 0 {
		o.cold += s.epochProgress / committed
	}
	return o
}

// preferAltSet is rule 1 between keeping the held nodes and the alternative
// set (altSetOption): it compares the two by remaining run work, rent,
// restart cost, run horizon and remaining run budget, and reports whether
// the alternative wins (it is cheaper to finish, restart included, and still
// finishes; or, if neither finishes, it gets more work done).
func (s *FTTrainSimulator) preferAltSet(ctx context.Context, give []string, take []EA.NodeSpec) (planOption, bool) {
	alt := s.altSetOption(ctx, give, take)
	opts := []planOption{s.stayOption(ctx), alt}
	i := choosePlan(opts, s.runRemainingWork(), float64(max(s.maxTicks-s.Tick, 0)), s.runBudget()-s.ledger.spent, s.avoidGrow)
	return alt, i == 1
}

// moveOptions lists rule 1's options for giving up the held node `replace`:
// stay, or one node of a compatible type instead -- its own type included,
// as for batch (a type's nodes may be priced differently, and an Anywhere
// request is filled by the cheapest free node) -- at the root scope and,
// topology-aware, at each scope relative to another held node that shows a
// free node.
func (s *FTTrainSimulator) moveOptions(ctx context.Context, replace string) []planOption {
	opts := []planOption{s.stayOption(ctx)}
	for _, t := range s.types {
		for _, spec := range s.candidateGrowSpecs(t) {
			if spec.RelTo == replace {
				continue
			}
			if spec.Locality != trainLocalityAnywhere {
				if b, err := readBook(ctx, s.eaapi, spec.NodeType, spec.Locality, spec.RelTo); err != nil || b.BestAsk <= 0 {
					continue // the scope shows no free node
				}
			}
			o := s.altSetOption(ctx, []string{replace}, []EA.NodeSpec{spec})
			if !o.available || s.paused.blocks(spec.NodeType, o.price, s.Urgency()) {
				continue // paused under rule 3 at this price, as in planGrowth
			}
			opts = append(opts, o)
		}
	}
	return opts
}

// considerMove gives up one held node for another when rule 1 prefers that
// to staying: the new node is cheaper by more than the restart costs over the
// rest of the run, and the run still reaches its goal by the horizon (or, if
// no option does, the move gets more work done within the budget). One move
// at a time, only between deployed nodes, with no other request pending. The
// held node is released when its replacement arrives (completeSwap), so train
// is never left without it while the request waits. Under a posted price all
// nodes of a type cost the same, so a move never pays.
func (s *FTTrainSimulator) considerMove(ctx context.Context) {
	if s.swapFrom != "" && s.grow_blk == 0 {
		s.swapFrom, s.swapTo = "", "" // the replacement was refused, lost or cancelled
	}
	if s.Tick < s.nextMoveCheck || s.swapFrom != "" || s.grow_blk > 0 || s.epochRestartRequested || len(s.cluster.nodes) == 0 {
		return
	}
	s.nextMoveCheck = s.Tick + trainRecheckTicks
	if s.avoidGrow == nil {
		s.avoidGrow = map[string]int{}
	}
	pruneAvoid(s.avoidGrow, s.Tick)
	work, left := s.runRemainingWork(), float64(max(s.maxTicks-s.Tick, 0))
	budget := s.runBudget() - s.ledger.spent
	for _, x := range sortedKeys(s.cluster.nodes) {
		if _, ok := s.deployedNodes[x]; !ok {
			continue // still integrating
		}
		opts := s.moveOptions(ctx, x)
		i := choosePlan(opts, work, left, budget, s.avoidGrow)
		if i < 0 || opts[i].stay {
			continue
		}
		c := opts[i]
		log.Printf("[fttrain_fsm] app=train-app_%s tick=%d move %s -> %s locality=%s relTo=%s (stay: finish %.0f spend_rate %.3f; move: finish %.0f spend_rate %.3f; horizon %.0f)",
			os.Getenv("LFC_APP_IDX"), s.Tick, x, c.spec.NodeType, c.spec.Locality, c.spec.RelTo,
			opts[0].finishTicks(work), opts[0].spendRate, c.finishTicks(work), c.spendRate, left)
		s.swapFrom, s.swapTo = x, machTypeOf(c.spec.NodeType)
		s.lastGrowKey = specKey(c.spec)
		s.planned = plannedPrices{}
		s.planned.set(c.spec.NodeType, c.price)
		if _, err := s.eaapi.Grow(ctx, c.spec.NodeType, c.spec.Locality, c.spec.RelTo); err != nil {
			log.Printf("[fttrain_fsm] move grow failed for %s: %v", c.spec.NodeType, err)
			s.swapFrom, s.swapTo = "", ""
			return
		}
		s.grow_blk++
		s.growIntentTick = s.Tick
		return
	}
}

// completeSwap releases the node a move replaces once its replacement (a node
// of the requested type) has arrived. Caller holds s.mu.
func (s *FTTrainSimulator) completeSwap(ctx context.Context, added string) {
	if s.swapFrom == "" || machTypeOf(added) != s.swapTo {
		return
	}
	from := s.swapFrom
	s.swapFrom, s.swapTo = "", ""
	if _, held := s.cluster.nodes[from]; held {
		log.Printf("[fttrain_fsm] move complete: releasing %s for %s", from, added)
		if _, err := s.eaapi.Shrink(ctx, from); err != nil {
			log.Printf("[fttrain_fsm] move release of %s failed: %v", from, err)
		}
	}
}

// strandedNodes are the deployed nodes that have no held peer in their
// scale-up domain, as the tenant believes it (the law of
// clusterThroughputFromNodeMap over the scopes it requested), and no free
// partner either (the book SameSocket relative to the node shows no ask; if
// it did, growth or a single move would take it). A lone node counts too: a
// tenant on a network where a node in another domain is worth less than none
// (2 x 0.41 x eta(2) < 1) cannot grow past it. A topology-oblivious tenant
// values types only, so for it no node is ever stranded.
func (s *FTTrainSimulator) strandedNodes(ctx context.Context) []string {
	if !s.topologyAware || len(s.cluster.nodes) == 0 {
		return nil
	}
	out := []string{}
	for _, x := range sortedKeys(s.cluster.nodes) {
		if _, ok := s.deployedNodes[x]; !ok {
			continue
		}
		best := 0.0
		for y, info := range s.cluster.nodes {
			if y != x {
				best = max(best, trainLocalityMultiplier(trainNodeRelation(s.cluster.nodes[x], info)))
			}
		}
		if best >= 1.0 {
			continue
		}
		if b, err := readBook(ctx, s.eaapi, machTypeOf(x), trainLocalitySameSocket, x); err == nil && b.BestAsk > 0 {
			continue
		}
		out = append(out, x)
	}
	return out
}

// consolidationProbeTicks is what a probe costs in rent: the probe node is
// held from the tick its request fills until its partner's book is read (the
// same event), released at the next tick if it has no free partner.
const consolidationProbeTicks = 2

// consolidationOption is rule 1's alternative of giving up the stranded nodes
// `give` (one or two) for a co-located pair found elsewhere. The tenant may
// query only scopes relative to nodes it holds (paper, Design, Price Discovery),
// so it cannot ask for "a free pair": it probes with one Anywhere node and,
// if that node's socket shows a free node, takes it as the partner. Valued as
// altSetOption(give, two root-scope nodes) -- rent from the books, restart =
// cold start plus the epoch progress redone -- with the two new nodes
// believed co-located, and the probe's rent (one more node for
// consolidationProbeTicks) added to the spend.
func (s *FTTrainSimulator) consolidationOption(ctx context.Context, nodeType string, give []string) planOption {
	any := EA.NodeSpec{NodeType: nodeType, Locality: trainLocalityAnywhere}
	o := s.altSetOption(ctx, give, []EA.NodeSpec{any, any})
	if !o.available {
		return o
	}
	nodes := s.currentCommittedNodeMap()
	for _, g := range give {
		delete(nodes, g)
	}
	a := synthesizeNodeInfo(nodes, trainLocalityAnywhere, "")
	nodes[nodeType+"_probe"] = a
	nodes[nodeType+"_partner"] = NodeInfo{ScaleOutID: a.ScaleOutID, ScaleUpID: a.ScaleUpID, SocketID: a.SocketID, NumaID: a.NumaID + 1}
	o.rate = s.clusterThroughputFromNodeMap(nodes)
	o.spec = any
	if f := o.finishTicks(s.runRemainingWork()); f > 0 && !math.IsInf(f, 1) {
		o.spendRate += o.price / 2 * consolidationProbeTicks / f
	}
	return o
}

// considerConsolidation lets a tenant that holds stranded nodes (no held peer
// in their scale-up domain, no free partner) give one or two of them up for a
// co-located pair, when
// rule 1 prefers that to staying: the remaining work gains more than the
// restart costs, the deadline holds and the budget allows it (choosePlan, as
// for considerMove; it runs after considerMove, so a single move next to a held
// node -- a free partner of a stranded node -- is preferred when it exists).
// It requests one Anywhere node as a probe; advanceConsolidation takes it on.
// Same rule in every setting: a topology-oblivious tenant values types only,
// so it never holds a stranded node and never consolidates.
func (s *FTTrainSimulator) considerConsolidation(ctx context.Context) {
	if s.consolStage == 2 && s.grow_blk == 0 {
		s.abandonConsolidation(ctx, "partner request lost") // the partner request was refused, lost or timed out
	}
	if s.consolStage == 1 && s.grow_blk == 0 {
		s.consolStage, s.consolGive = 0, nil // the probe request was refused, lost or timed out
	}
	if s.consolStage != 0 || s.swapFrom != "" || s.grow_blk > 0 || s.epochRestartRequested || s.Tick < s.consolNotUntil {
		return
	}
	stranded := s.strandedNodes(ctx)
	if len(stranded) == 0 {
		return
	}
	give := stranded[:min(2, len(stranded))]
	t := machTypeOf(give[0])
	if machTypeOf(give[len(give)-1]) != t || len(s.cluster.nodes)-len(give)+2 > trainMaxNodes() {
		return
	}
	alt := s.consolidationOption(ctx, t, give)
	if s.paused.blocks(t, alt.price/2, s.Urgency()) {
		return // paused under rule 3 at this price, as in planGrowth
	}
	opts := []planOption{s.stayOption(ctx), alt}
	if i := choosePlan(opts, s.runRemainingWork(), float64(max(s.maxTicks-s.Tick, 0)), s.runBudget()-s.ledger.spent, nil); i != 1 {
		return
	}
	work := s.runRemainingWork()
	log.Printf("[fttrain_fsm] app=train-app_%s tick=%d consolidate: probe %s Anywhere to replace %v (stay: finish %.0f spend_rate %.3f; consolidated: finish %.0f spend_rate %.3f; horizon %d)",
		os.Getenv("LFC_APP_IDX"), s.Tick, t, give, opts[0].finishTicks(work), opts[0].spendRate, alt.finishTicks(work), alt.spendRate, max(s.maxTicks-s.Tick, 0))
	s.planned = plannedPrices{}
	s.planned.set(t, alt.price/2)
	if _, err := s.eaapi.Grow(ctx, t, trainLocalityAnywhere, ""); err != nil {
		log.Printf("[fttrain_fsm] consolidation probe failed: %v", err)
		return
	}
	s.consolGive, s.consolStage = append([]string(nil), give...), 1
	s.grow_blk++
	s.growIntentTick = s.Tick
}

// advanceConsolidation moves a consolidation on when the node it asked for
// arrives; any other arrival (a node of another type, an extra request of
// planGrowth, a late fill of an earlier order) leaves the stage unchanged.
// Stage 1: the probe (the consolidation's type, requested Anywhere) arrived;
// if its socket shows a free node, ask for it (SameSocket relative to the
// probe), else release the probe and probe again no earlier than
// growAvoidTicks later, doubled for every consecutive probe that failed.
// Releasing the probe restarts the epoch only if the probe was deployed by
// then (it arrived outside Running, or a checkpoint fell in between); the
// decision does not count that. Stage 2: the partner (SameSocket relative to
// the probe) arrived; release the stranded nodes (the epoch restarts on the
// new set, the restart the decision counted). Caller holds s.mu.
func (s *FTTrainSimulator) advanceConsolidation(ctx context.Context, added, locality, relTo string) {
	switch s.consolStage {
	case 1:
		if len(s.consolGive) == 0 || machTypeOf(added) != machTypeOf(s.consolGive[0]) || locality != trainLocalityAnywhere {
			return
		}
		s.consolProbe = added
		b, err := readBook(ctx, s.eaapi, machTypeOf(added), trainLocalitySameSocket, added)
		if err != nil || b.BestAsk <= 0 {
			log.Printf("[fttrain_fsm] consolidation probe %s has no free partner: releasing it", added)
			s.abandonConsolidation(ctx, "no free partner")
			s.consolNotUntil = s.Tick + growAvoidTicks<<min(s.consolFailed, 4)
			s.consolFailed++
			return
		}
		if _, err := s.eaapi.Grow(ctx, machTypeOf(added), trainLocalitySameSocket, added); err != nil {
			s.abandonConsolidation(ctx, "partner request failed")
			return
		}
		s.consolStage = 2
		s.consolFailed = 0
		s.grow_blk++
		s.growIntentTick = s.Tick
		log.Printf("[fttrain_fsm] consolidation probe %s: partner requested (SameSocket)", added)
	case 2:
		if machTypeOf(added) != machTypeOf(s.consolProbe) || locality != trainLocalitySameSocket || relTo != s.consolProbe {
			return
		}
		log.Printf("[fttrain_fsm] consolidation complete: %s + %s replace %v", s.consolProbe, added, s.consolGive)
		for _, g := range s.consolGive {
			if _, held := s.cluster.nodes[g]; held {
				if _, err := s.eaapi.Shrink(ctx, g); err != nil {
					log.Printf("[fttrain_fsm] consolidation release of %s failed: %v", g, err)
				}
			}
		}
		s.consolStage, s.consolGive, s.consolProbe = 0, nil, ""
	}
}

// abandonConsolidation releases the probe node, if held, and ends the
// consolidation. Caller holds s.mu.
func (s *FTTrainSimulator) abandonConsolidation(ctx context.Context, why string) {
	if p := s.consolProbe; p != "" {
		if _, held := s.cluster.nodes[p]; held {
			log.Printf("[fttrain_fsm] consolidation abandoned (%s): releasing probe %s", why, p)
			if _, err := s.eaapi.Shrink(ctx, p); err != nil {
				log.Printf("[fttrain_fsm] release of probe %s failed: %v", p, err)
			}
		}
	}
	s.consolStage, s.consolGive, s.consolProbe = 0, nil, ""
}

func (s *FTTrainSimulator) Simulate(ctx context.Context) {
	s.ea_is_up.Store(false)
	go func() {
		url := "http://localhost:8080/events"
		backoff := 100 * time.Millisecond
		for {
			if err := s.listenEvents(url); err != nil {
				log.Printf("listener error: %v", err)
			}
			time.Sleep(backoff)
			if backoff < 2*time.Second {
				backoff *= 2
			}
		}
	}()
	if !waitForEAUp(ctx, &s.ea_is_up) {
		return
	}
	tickStart, started := waitForWorkloadStartAt(ctx, appStartDelay("TRAIN", s.start_time))
	if !started {
		return
	}
	// One shared tick grid for every tenant of the run (see tickClock).
	clock := newTickClock(tickStart, simTickPeriod())
	availableTypes := s.availableCataloguedTypes(ctx)
	s.types = availableTypes
	if len(availableTypes) == 0 {
		log.Fatal("[fttrain_fsm] no catalogued machine types are available in the market")
	}
	for !s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
		s.mu.Lock()
		// fcfs-spot: a spot tenant that could no longer afford a preemption
		// becomes on-demand (tier.go); a no-op in every other arm.
		if s.Tick < s.maxTicks {
			s.tier.check(ctx, s.eaapi, "train-app_"+os.Getenv("LFC_APP_IDX"), s.Tick, "",
				s.runRemainingWork()+s.epochProgress, float64(max(s.maxTicks-s.Tick, 0)),
				s.Cold_start_time(EA.NodeSpec{})*s.PricingReconfigScale(), max(s.Committed_work_per_time(), s.tierRate))
		}
		// Release grow intent that the market never filled. Requests still
		// waiting are kept (in FCFS a waiting request holds its queue place).
		// Requests train no longer wants -- at its node cap, or no waiting type
		// would add useful work -- are cancelled; lost/refused ones are
		// released, so the planner can ask again.
		if s.grow_blk > 0 && s.Tick-s.growIntentTick > growIntentTimeoutTicks {
			if open, err := s.eaapi.OpenBuysByType(ctx); err != nil {
				log.Printf("[fttrain_fsm] open-buys query failed: %v", err)
			} else if waiting := sumCounts(open); waiting > 0 && !s.stillWants(open) {
				if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
					log.Printf("[fttrain_fsm] cancelling unwanted grows failed: %v", err)
				}
				log.Printf("[fttrain_fsm] waiting grows no longer wanted; cancelled %v, grow_blk %d -> 0", open, s.grow_blk)
				s.grow_blk = 0
			} else {
				n := releasePendingGrows(s.grow_blk, waiting)
				log.Printf("[fttrain_fsm] grow intent timed out after %d ticks: grow_blk %d -> %d (kept %v)",
					s.Tick-s.growIntentTick, s.grow_blk, n, open)
				s.grow_blk = n
				s.keptWaiting = nil
				if n > 0 {
					s.keptWaiting = map[string]int{}
					for t, k := range open {
						s.keptWaiting[machTypeOf(t)] += k
					}
				}
			}
			s.growIntentTick = s.Tick
			s.avoidLastGrow()
			s.debugTrainStateLocked("grow_intent_expired")
		}
		switch s.State {
		case FTTrainStateIdle:
			s.work2do = s.workPepo
			s.budget = s.budgPepo
		case FTTrainStateRunning:
			// Decrement work to do
			workThisTick := min(s.Current_work_per_time(), s.work2do)
			s.totalWork = s.totalWork + max(0.0, workThisTick)
			s.epochProgress = s.epochProgress + max(0.0, workThisTick)
			s.work2do = max(0.0, s.work2do-s.Current_work_per_time())
			s.budget = s.budget - s.Get_instantaneous_spend()
			if s.work2do <= 0 { // completed an epoch
				s.epochs = s.epochs - 1
				s.work2do = s.workPepo
				s.budget = s.budgPepo
				s.epochProgress = 0
				s.checkpointDue = true
			}
			if !s.reconfig.hasActive() {
				s.planGrowth(ctx)
				s.considerMove(ctx)
				s.considerConsolidation(ctx)
			}
		case FTTrainStateCheckpointing:
			// [Planner] re-plan at every checkpoint
			s.nextGrowCheck = 0
			s.checkpointDue = false
		case FTTrainStateReconfiguring:
			s.activatePendingIntegrations("checkpoint")
			s.reconfigInProg = s.planGrowth(ctx) || s.reconfig.hasActive() || len(s.pendingIntegration) > 0
			if !s.reconfigInProg {
				s.promoteCurrentClusterToDeployed("checkpoint_complete")
			} else {
				s.resumeWhileGrowSettles()
			}
		case FTTrainStateDone:
			if len(s.cluster.nodes) != 0 {
				s.debugTrainStateLocked("done_before_shrink")
			}
			train_done := s.epochs <= 0
			throughput := 0.0
			if s.Tick > 0 {
				throughput = s.totalWork / float64(s.Tick)
			}
			s.stats.hold(int64(s.start_time), int64(s.Tick), s.totalWork, train_done, throughput, map[string]any{
				"achieved_throughput": throughput,
				"goal_attainment":     s.goalAttainment(),
				"total_spend":         s.totalSpend,
			})
			if !s.ledger.exhausted {
				s.stats.flush(&s.ledger)
			}
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "fttrain_fsm", true)
		case FTTrainStateTimedOut:
			if len(s.cluster.nodes) != 0 {
				s.debugTrainStateLocked("timedout_before_shrink")
			}
			// slo_rate is work per tick. A tenant that ran out of budget before
			// the horizon is scored over the whole run (maxTicks), not only the
			// ticks it reached; at the horizon both are the same.
			throughput := 0.0
			if span := max(s.Tick, s.maxTicks); span > 0 && s.ledger.exhausted {
				throughput = s.totalWork / float64(span)
			} else if s.Tick > 0 {
				throughput = s.totalWork / float64(s.Tick)
			}
			s.stats.hold(int64(s.start_time), int64(s.Tick), s.totalWork, false, throughput, map[string]any{
				"achieved_throughput": throughput,
				"timed_out":           true,
				"run_budget":          s.runBudget(),
				"goal_attainment":     s.goalAttainment(),
				"total_spend":         s.totalSpend,
			})
			if !s.ledger.exhausted {
				s.stats.flush(&s.ledger)
			}
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "fttrain_fsm", true)
		case FTTrainStateFinished:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugTrainStateLocked("finished_waiting_for_cluster_drain")
			}
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "fttrain_fsm", false) // a node that filled after Done/TimedOut
			if len(s.cluster.nodes) == 0 {
				s.stats.flush(&s.ledger) // a bankrupt tenant reports once drained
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
		case FTTrainStateIdle:
			nextState = FTTrainStateCheckpointing
		case FTTrainStateRunning:
			if s.epochs <= 0 {
				nextState = FTTrainStateDone
			} else if s.Tick >= s.maxTicks && !trainRunToCompletion() {
				nextState = FTTrainStateTimedOut
			} else if s.epochRestartRequested {
				nextState = FTTrainStateCheckpointing
			} else if s.checkpointDue && ((s.epochs % s.chkpFreq) == 0) {
				nextState = FTTrainStateCheckpointing
			} else if s.Current_work_per_time() == 0 {
				nextState = FTTrainStateCheckpointing
			}
		case FTTrainStateCheckpointing:
			nextState = FTTrainStateReconfiguring
		case FTTrainStateReconfiguring:
			// if reconfigure done
			if s.Tick >= s.maxTicks && !trainRunToCompletion() {
				nextState = FTTrainStateTimedOut
			}
			if s.reconfigInProg == false {
				nextState = FTTrainStateRunning
			}
			// Deployed capacity is productive now; any remaining grow settles in
			// the background.
			if nextState == s.State && len(s.deployedNodes) > 0 && s.work2do > 0 {
				nextState = FTTrainStateRunning
			}
		case FTTrainStateDone:
			nextState = FTTrainStateFinished
		case FTTrainStateTimedOut:
			nextState = FTTrainStateFinished
		case FTTrainStateFinished:
			nextState = FTTrainStateFinished
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		if s.Tick%1 == 0 {
			log.Printf("In state %d with tick at %d and cluster size at %d\n", s.State, s.Tick, len(s.cluster.nodes))
		}

		spendPerInterval := s.Get_instantaneous_spend() * float64(s.Interval)
		log.Printf("[%s] TRACE | CurrClustTput:%.3f CurrClustSpend:%.3f", time.Now().Format("2006-01-02 15:04:05"), s.Current_work_per_time(), spendPerInterval)
		nextState = s.payTick(spendPerInterval, nextState)
		// Promote each node as its own reconfiguration completes, whatever else
		// is still pending.
		for _, machine := range s.reconfig.tick("completed") {
			if _, held := s.cluster.nodes[machine]; !held {
				continue
			}
			if _, already := s.deployedNodes[machine]; already {
				continue
			}
			s.deployedNodes[machine] = struct{}{}
			s.debugTrainStateLocked("reconfig_complete_promote")
		}
		s.State = nextState
		s.eaapi.StepEA(ctx)
		s.mu.Unlock()
		clock.wait()
		s.Tick += s.Interval
	}
}

// stillWants reports whether train still wants a node of a type it has a
// grow request waiting for: below its node cap, and the node would add useful
// work toward the run goal.
func (s *FTTrainSimulator) stillWants(open map[string]int) bool {
	if len(s.cluster.nodes) >= trainMaxNodes() {
		return false
	}
	for t, n := range open {
		if n > 0 && s.Useful_rate(EA.NodeSpec{NodeType: machTypeOf(t), Locality: trainLocalityAnywhere}, "GROW") > 0 {
			return true
		}
	}
	return false
}

func (s *FTTrainSimulator) Stop() {
	s.closeSim = true
}

func (s *FTTrainSimulator) Remaining_work() float64 {
	return s.work2do
}

// Remaining_time is the ticks left in the current per-epoch SLO window. It is
// floored at 0 and re-anchored to the full window at each epoch reset (work2do
// is set to workPepo), so train's bid sees a fresh window each epoch, exactly
// like batch-app's `deadline`.
func (s *FTTrainSimulator) Remaining_time() int {
	// epochProgress is work completed this epoch; with a target throughput the
	// elapsed ticks are epochProgress / rate. We bound the remaining window so
	// the bid's gap term is well-defined even mid-reconfig (rate==0).
	if s.State != FTTrainStateRunning {
		return s.sloWindowTicks
	}
	rate := s.Committed_work_per_time()
	if rate <= 0 {
		return s.sloWindowTicks
	}
	elapsed := int(s.epochProgress / rate)
	rem := s.sloWindowTicks - elapsed
	if rem < 0 {
		rem = 0
	}
	return rem
}

// SLO_penalty is train's base value for a node when it is on track (gap==0).
// Mirrors batch-app's SLO_penalty so both apps bid on the same opportunity-cost
// scale and are directly comparable in LFC's auction.
func (s *FTTrainSimulator) SLO_penalty() float64 {
	return s.sloPenalty
}

// utilityGap is the per-epoch SLO gap: the work train will NOT finish in the
// remaining window at its current rate. 0 means on track (or ahead); >0 means
// train will miss its per-epoch SLO by that many work units. This is the
// opportunity-cost quantity the bid should be proportional to.
func (s *FTTrainSimulator) utilityGapForWorkRate(rate float64) float64 {
	return max(0.0, s.Remaining_work()-float64(max(s.Remaining_time(), 0))*rate)
}

// Current_utility_gap is the SLO gap at train's committed (current) rate.
func (s *FTTrainSimulator) Current_utility_gap() float64 {
	return s.utilityGapForWorkRate(s.Committed_work_per_time())
}

// Value_per_utility_gap_for_gap is the value train assigns per unit of SLO gap,
// mirroring batch-app: base SLO_penalty plus a miss-penalty that grows as the
// remaining work shrinks (a miss costs more when there is less time to recover).
func (s *FTTrainSimulator) Value_per_utility_gap_for_gap(gap float64) float64 {
	base := s.SLO_penalty()
	if gap <= 0 {
		return base
	}
	remainingWork := max(s.Remaining_work(), 1.0)
	missPenaltyPerGap := (s.missPenaltyCoeff * s.initialBudget) / remainingWork
	return base + missPenaltyPerGap
}

// Profiled_marginal_gap_reduction is how much the SLO gap shrinks (GROW) or
// grows (SHRINK) if a node is added/removed — the true marginal value of the
// node to train's SLO attainment. 0 when the node cannot improve the gap
// (e.g. train is already ahead, or the node adds no throughput).
func (s *FTTrainSimulator) Profiled_marginal_gap_reduction(n EA.NodeSpec, gs string) float64 {
	currentGap := s.Current_utility_gap()
	_, newTput := s.Profiled_marginal_util_tput(n, gs)
	projectedGap := s.utilityGapForWorkRate(newTput)
	switch gs {
	case "GROW":
		return max(0.0, currentGap-projectedGap)
	case "SHRINK":
		return max(0.0, projectedGap-currentGap)
	default:
		return 0.0
	}
}

// goalAttainment is the fraction of this run's goal that was actually achieved,
// in [0,1], defined identically for batch/infer/train so the three are
// comparable. Train's goal is epochsTotal epochs of workPepo work each.
// Note slo_rate is NOT this: for train it carries raw throughput (work/tick)
// and can exceed 1.0, while batch reports a clamped fraction. Use
// goal_attainment for cross-app comparison and thresholds.
func (s *FTTrainSimulator) goalAttainment() float64 {
	goal := float64(s.epochsTotal) * s.workPepo
	if goal <= 0 {
		return 0.0
	}
	return min(1.0, s.totalWork/goal)
}

// runBudget is the most train may spend over its run: its per-epoch budget for
// each of its epochs. The per-epoch budget (s.budget, reset at every epoch) is
// train's valuation; this is its hard limit, the counterpart of batch's and
// infer's run budgets.
func (s *FTTrainSimulator) runBudget() float64 {
	return s.initialBudget * float64(max(s.epochsTotal, 1))
}

// payTick charges one tick against the run budget (spendLedger) and returns
// the state to move to: out of budget, train stops in this tick (TimedOut
// reports and releases the nodes), so no unpaid tick is credited work.
func (s *FTTrainSimulator) payTick(spend float64, next FTTrainState) FTTrainState {
	s.ledger.noteDrain(s.Tick, len(s.cluster.nodes))
	s.totalSpend += s.ledger.charge(spend, s.runBudget(), s.Tick, "fttrain_fsm")
	s.lastRent = spend
	if s.ledger.exhausted && next != FTTrainStateDone && next != FTTrainStateTimedOut && next != FTTrainStateFinished {
		next = FTTrainStateTimedOut
	}
	return next
}

func (s *FTTrainSimulator) Remaining_budget() float64 {
	return s.budget
}

func (s *FTTrainSimulator) Get_instantaneous_spend() float64 {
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

func (s *FTTrainSimulator) Current_work_per_time() float64 {
	// Deployed nodes are already integrated and productive. A later grow that is
	// still reconfiguring must not erase the throughput they produce.
	if len(s.deployedNodes) > 0 {
		return s.deployedWorkPerTime()
	}
	if s.reconfig.hasActive() {
		return 0.0
	}
	return s.deployedWorkPerTime()
}

// Profiling Results
// These can be read in from a CSV but for random, they are random.
func (s *FTTrainSimulator) Profiled_marginal_util_availability(_ EA.NodeSpec, _ string) (float64, float64) {
	return s.rng.Float64() * 3, s.rng.Float64() * 3
}

// GROW: Cost of cluster(add machine) divided by cost of cluster(current).
// SHRINK: Cost of cluster(current) divided by cost of cluster(remove machine).
func (s *FTTrainSimulator) Profiled_marginal_util_tput(n EA.NodeSpec, gs string) (float64, float64) {
	curr_cluster_tput := s.Committed_work_per_time()
	new_cluster_tput := curr_cluster_tput
	if gs == "GROW" {
		locality := n.Locality
		if locality == "" {
			locality = trainLocalityAnywhere
		}
		new_cluster_tput = s.throughputWithHypotheticalGrow(n.NodeType, locality, n.RelTo)
	}
	if gs == "SHRINK" {
		new_cluster_tput = s.throughputWithHypotheticalShrink(n.NodeType)
	}
	return curr_cluster_tput, new_cluster_tput
}

// Value_per_work is train's value of one unit of remaining work:
// v = p + m * B_rem / W_rem (defaults p = 0, m = 1; see ratebid.go), the larger
// of the epoch value (epoch budget over this epoch's work) and the run value
// (run budget left over the run's remaining work).
//
// The run value is the paper's rule (appendix: "a tenant bids its remaining
// budget per unit of remaining work"). It is 0 once the run budget is spent or
// no run work is left.
func (s *FTTrainSimulator) Value_per_work() float64 {
	epoch := budgetValuePerWork(s.sloPenalty, s.missPenaltyCoeff, s.budget, s.work2do)
	runWork := s.runRemainingWork()
	runLeft := s.runBudget() - s.ledger.spent
	if runWork <= 0 || runLeft <= 0 {
		return epoch
	}
	return max(epoch, budgetValuePerWork(s.sloPenalty, s.missPenaltyCoeff, runLeft, runWork))
}

// Useful_rate is the work per tick node n adds toward finishing the epoch
// within its SLO window (GROW), or the shortfall per tick its loss would open
// (SHRINK), per tick of the time the node is held. Train's runtime model:
// deployed nodes keep training while a new one integrates (only the new
// node's own cold start is idle), but losing a node mid-epoch restarts the
// epoch from the last checkpoint, so the progress made this epoch is lost
// even for an otherwise surplus node. Throughput deltas come from the same
// data-parallel / topology law as realized progress.
func (s *FTTrainSimulator) Useful_rate(n EA.NodeSpec, gs string) float64 {
	horizon := float64(max(s.Remaining_time(), 1))
	committed, projected := s.Profiled_marginal_util_tput(n, gs)
	cold := s.Cold_start_time(n) * s.PricingReconfigScale()
	runLeft := float64(max(s.maxTicks-s.Tick, 1))
	switch gs {
	case "GROW":
		// Marginal throughput toward the run's goal (all epochs by the run
		// horizon). A node bought now serves every remaining epoch, so its
		// cold start is amortised over the run.
		delta := projected - committed
		gap := s.runGapForRate(committed)
		if delta <= 0 || gap <= 0 {
			return 0.0 // adds nothing, or the run is on track: not needed
		}
		closed := min(gap, delta*max(0.0, runLeft-cold))
		if closed <= 0 {
			return 0.0
		}
		return closed / (cold + closed/delta)
	case "SHRINK":
		// The larger of the per-epoch loss (gap opened in this window plus the
		// epoch progress a mid-epoch loss discards) and the run-level
		// gap its loss would open, so a node bought for the run goal is valued
		// for it when held.
		delta := max(0.0, committed-projected)
		epoch := 0.0
		opened := s.utilityGapForWorkRate(projected) - s.utilityGapForWorkRate(committed)
		lost := s.epochProgress // discarded by the epoch restart a loss forces
		if opened > 0 || lost > 0 {
			regain := 0.0
			if opened > 0 {
				regain = cold * delta // the cold start of getting the capacity back
			}
			hold := horizon
			if committed > 0 {
				hold = min(horizon, s.Remaining_work()/committed)
			}
			epoch = (opened + lost + regain) / max(hold, 1.0)
		}
		run := 0.0
		// Losing a node restarts the job on the nodes that remain: the
		// epoch progress is redone and they stall for a cold start before
		// they train again, so the gap the loss opens counts both.
		lossGap := max(0.0, s.runRemainingWork()+s.epochProgress-max(0.0, runLeft-cold)*projected)
		if runOpened := lossGap - s.runGapForRate(committed); runOpened > 0 {
			hold := runLeft
			if committed > 0 {
				hold = min(runLeft, s.runRemainingWork()/committed)
			}
			run = (runOpened + cold*delta) / max(hold, 1.0)
		}
		return max(epoch, run)
	}
	return 0.0
}

// Urgency is the time the run's remaining work needs at the committed rate
// (planner belief; holding nothing, after a cold start on the fastest type)
// over the ticks left to the run horizon (rule 2, deadline.go).
func (s *FTTrainSimulator) Urgency() float64 {
	best := 0.0
	for _, t := range s.types {
		best = max(best, s.Get_machtype_work_per_time(t))
	}
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	return urgencyOf(timeNeeded(s.runRemainingWork(), s.Committed_work_per_time(), cold, best), float64(s.maxTicks-s.Tick))
}

// urgencyAfterLoss is the urgency the run would have after giving up a node and
// getting it back: the epoch progress is redone and the restart comes on top of
// the remaining work (see batchslo_fsm.go).
func (s *FTTrainSimulator) urgencyAfterLoss() float64 {
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	rate := s.Committed_work_per_time()
	if rate <= 0 || s.runRemainingWork() <= 0 {
		return s.Urgency()
	}
	return urgencyOf(cold+(s.runRemainingWork()+s.epochProgress)/rate, float64(s.maxTicks-s.Tick))
}

// CanPause reports whether the run is far enough ahead to give up a node and
// still reach its goal after a restart: the epoch progress a loss discards is
// redone (rule 3, deadline.go).
func (s *FTTrainSimulator) CanPause() bool {
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	return canPause(s.runRemainingWork()+s.epochProgress, float64(s.maxTicks-s.Tick), cold, s.Committed_work_per_time())
}

// CanPauseAt is CanPause for giving up a node at rent: the run budget must
// also pay that rent for the rest of the run (canReturn, deadline.go).
func (s *FTTrainSimulator) CanPauseAt(rent float64) bool {
	cold := s.Cold_start_time(EA.NodeSpec{}) * s.PricingReconfigScale()
	return s.CanPause() && canReturn(rent, s.runBudget()-s.ledger.spent, s.runRemainingWork()+s.epochProgress, float64(s.maxTicks-s.Tick), s.Committed_work_per_time(), cold)
}

// UrgentBid is the value of what n contributes (epoch budget per unit of epoch
// work times its useful rate), scaled by run urgency and capped by what the
// remaining run budget pays per tick over n's hold.
func (s *FTTrainSimulator) UrgentBid(n EA.NodeSpec, gs string) float64 {
	value := s.Value_per_work() * s.Useful_rate(n, gs)
	left := s.runBudget() - s.ledger.spent
	committed, hold := s.lastRent, planHoldTicks(s.runRemainingWork(), s.Committed_work_per_time()+s.Get_machtype_work_per_time(machTypeOf(n.NodeType)), s.maxTicks-s.Tick)
	if gs == "SHRINK" {
		committed, hold = 0, planHoldTicks(s.runRemainingWork(), s.Committed_work_per_time(), s.maxTicks-s.Tick)
	}
	u := s.Urgency()
	if gs == "SHRINK" && growFastest() {
		u = s.urgencyAfterLoss()
	}
	bid := urgentPrice(value, u, budgetRate(left, hold, committed))
	if gs == "GROW" && s.grow_blk > 0 {
		bid = s.planned.floor(n.NodeType, bid)
	}
	return bid
}

// runRemainingWork is the work left to the run's goal (all remaining epochs).
func (s *FTTrainSimulator) runRemainingWork() float64 {
	return max(0.0, float64(s.epochs)*s.workPepo-s.epochProgress)
}

// runGapForRate is the work the run would miss by its horizon at `rate`.
func (s *FTTrainSimulator) runGapForRate(rate float64) float64 {
	return max(0.0, s.runRemainingWork()-float64(max(s.maxTicks-s.Tick, 0))*rate)
}

// Static_limit is the per-tick rate a NON-price-aware train tenant will pay for
// node n: the on-demand and spot limit strategies in cmd/train-app. Same shape
// as BatchSLOSimulator.Static_limit, with the run's quantities frozen at their
// starting values -- the epoch budget over one epoch's work is the value of a
// unit of work, and a node bought at the start serves every epoch, so its cold
// start is amortised over the whole run. Nothing here depends on the market,
// on the epoch the tenant currently sits in, or on what it has already spent,
// which is exactly what makes it a fixed limit rather than a valuation.
func (s *FTTrainSimulator) Static_limit(n EA.NodeSpec) float64 {
	nodeRate := s.Get_machtype_work_per_time(machTypeOf(n.NodeType))
	if nodeRate <= 0 {
		return 0.0
	}
	cold := s.Cold_start_time(n) * s.PricingReconfigScale()
	runWork := float64(s.epochsTotal) * s.workPepo
	runLeft := float64(max(s.maxTicks, 1))
	closed := min(runWork, nodeRate*max(0.0, runLeft-cold))
	if closed <= 0 {
		return 0.0
	}
	v := budgetValuePerWork(s.sloPenalty, s.missPenaltyCoeff, s.initialBudget, s.workPepo)
	return v * closed / (cold + closed/nodeRate)
}

func (s *FTTrainSimulator) CalcNodePrice(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	if gs == "SHRINK" && s.NodePricingProtected(n) {
		return max(max(b.BestBid, b.BestAsk, b.Rent), 1.0) + 0.01
	}
	// Budget-driven rate bid (ratebid.go): the value of a unit of remaining
	// work (the larger of the epoch and the run value, Value_per_work), times the work per tick the node
	// contributes toward the per-epoch SLO window (GROW) or the shortfall its
	// loss would open plus the epoch progress a mid-epoch loss discards
	// (SHRINK). On track with no gap, extra nodes are bid at the floor so LFC
	// hands them to whoever needs them; a node whose loss opens no gap is
	// asked at the floor at the next checkpoint.
	// Scaled by run urgency, capped by what the run budget pays per tick
	// (deadline rule 2, deadline.go).
	valuePerWork := s.Value_per_work()
	useful := s.Useful_rate(n, gs)
	retPrice := max(bidFloor, s.UrgentBid(n, gs))
	if gs == "SHRINK" && (useful > 0 || s.Surplus(n, gs)) && s.accepted.keep(n.NodeType, b.Rent, s.planned.get(n.NodeType)) {
		retPrice = max(retPrice, b.Rent+0.01) // the plan accepted this rent: keep
	}
	if gs == "SHRINK" && s.plannedNode(n) && s.CanPause() && !s.CanPauseAt(b.Rent) {
		// Ahead, but the run budget could not pay this rent after a restart:
		// no evidence it could come back, so hold as when not ahead.
		retPrice = max(retPrice, max(b.BestBid, b.BestAsk, b.Rent)+0.01)
	}
	if gs == "SHRINK" && retPrice < b.Rent && s.CanPauseAt(b.Rent) {
		s.paused.note(n.NodeType, b.Rent) // the EA gives it up: a rule-3 pause
	}
	log.Printf("[train-app pricing] gs=%s node=%s locality=%s relTo=%s bestBid=%.3f bestAsk=%.3f cur_gap=%.3f value_per_work=%.3f useful_rate=%.3f urgency=%.3f remain_time=%d budget=%.2f work2do=%.2f price=%.3f",
		gs, n.NodeType, n.Locality, n.RelTo, b.BestBid, b.BestAsk, s.Current_utility_gap(), valuePerWork, useful, s.Urgency(), s.Remaining_time(), s.budget, s.work2do, retPrice)
	return retPrice
}

// Checkpointing Helpers

func (s *FTTrainSimulator) Time_till_next_checkpoint(_ EA.NodeSpec) float64 {
	if s.State == FTTrainStateReconfiguring {
		return 0.0
	}
	cur_rate := s.checkpointProgressWorkPerTime()
	if cur_rate == 0 {
		cur_rate = 1.0
	}
	return s.Remaining_work() / cur_rate
}

func (s *FTTrainSimulator) Time_since_last_checkpoint(_ EA.NodeSpec) float64 {
	cur_rate := s.checkpointProgressWorkPerTime()
	if cur_rate == 0 {
		cur_rate = 1.0
	}
	return s.epochProgress / cur_rate
}

// Redundancy Helpers

// If true, we have enough replicas that a scale-up/scale-down has no immediate effect on our end-to-end metrics
func (s *FTTrainSimulator) In_redundant_buffer_zone(_ EA.NodeSpec) bool {
	// TODO: check whether there exist other nodes of this categorization
	return s.rng.Intn(2) == 0
}

// General Helpers

// Cold_start_time is the checkpoint/restart cost of reconfiguring training:
// ~2.5 min (Universal Checkpointing 1-4 min) at 1 tick = 6 s -> 25 ticks
// (the ~11 s Sailor replan is folded in).
func (s *FTTrainSimulator) Cold_start_time(_ EA.NodeSpec) float64 {
	return 25
}

// Planner functions

// SelectByLambda picks items that maximize sum(value - lambda*cost).
// If kMax > 0, returns up to kMax items with highest scores; otherwise all with score>0.
func SelectByLambda(NodeTputs, CostMatrix map[string]float64, lambda float64, kMax int) (chosen []string, totalVal, totalCost float64) {
	type sc struct {
		key   string
		score float64
		v     float64
		c     float64
	}
	scores := make([]sc, 0, len(NodeTputs))
	for k, v := range NodeTputs {
		c, ok := CostMatrix[k]
		if !ok {
			continue
		}
		s := v - lambda*c
		scores = append(scores, sc{key: k, score: s, v: v, c: c})
	}
	// Ties (e.g. two types with equal score) broken by name: the map order
	// is random per run.
	sort.Slice(scores, func(i, j int) bool {
		if scores[i].score != scores[j].score {
			return scores[i].score > scores[j].score
		}
		return scores[i].key < scores[j].key
	})

	if kMax > 0 {
		for i := 0; i < len(scores) && i < kMax; i++ {
			if scores[i].score <= 0 {
				break
			}
			chosen = append(chosen, scores[i].key)
			totalVal += scores[i].v
			totalCost += scores[i].c
		}
		return
	}

	for _, s := range scores {
		if s.score <= 0 {
			break
		}
		chosen = append(chosen, s.key)
		totalVal += s.v
		totalCost += s.c
	}
	return
}

func SelectByBudget(NodeTputs, CostMatrix map[string]float64, budget float64, kMax int) (chosen []string, totalVal, totalCost, lambda float64) {
	// Binary search lambda over a reasonable range
	lo, hi := 0.0, 1e6
	for iter := 0; iter < 40; iter++ { // ~1e-12 rel width
		mid := 0.5 * (lo + hi)
		ch, tv, tc := SelectByLambda(NodeTputs, CostMatrix, mid, kMax)
		if tc > budget {
			// too expensive ⇒ increase lambda to penalize cost more
			lo = mid
		} else {
			// under budget ⇒ we can afford to penalize cost less
			hi = mid
			chosen, totalVal, totalCost, lambda = ch, tv, tc, mid
		}
	}
	return
}

// Hold_ticks is the hold train must pay for from Remaining_budget if it takes
// node n at a posted price (FCFS arms). Train's budget is per epoch (budget is
// reset to budgPepo at each epoch), so the hold that budget pays for is the
// rest of the current epoch at its committed rate plus n, capped by the run.
func (s *FTTrainSimulator) Hold_ticks(n EA.NodeSpec) int {
	return planHoldTicks(s.work2do, s.Committed_work_per_time()+s.Get_machtype_work_per_time(machTypeOf(n.NodeType)), s.maxTicks-s.Tick)
}

// RunBudgetLeft is the run budget not yet spent: what the hard ledger and
// lfc bidding (UrgentBid, choosePlan) count, and what the posted-price rule
// must count too. The per-epoch budget (Remaining_budget) is the bidding
// scale, not a limit.
func (s *FTTrainSimulator) RunBudgetLeft() float64 {
	return s.runBudget() - s.ledger.spent
}

// RunHoldTicks is the run-level hold of n: the remaining run work at the
// rate with n, within the run horizon (as UrgentBid's GROW hold).
func (s *FTTrainSimulator) RunHoldTicks(n EA.NodeSpec) int {
	return planHoldTicks(s.runRemainingWork(), s.Committed_work_per_time()+s.Get_machtype_work_per_time(machTypeOf(n.NodeType)), s.maxTicks-s.Tick)
}

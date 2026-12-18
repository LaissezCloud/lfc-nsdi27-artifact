package fsms

import (
	"sort"
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	TG "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/tracegen"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type LLMInferState int

const (
	LLMInferStateIdle LLMInferState = iota
	LLMInferStateRunning
	LLMInferStateDone
	LLMInferStateFinished
)

type tickStats struct {
	arrived  float64
	capacity float64
}

type LLMInferSimulator struct {
	// growTypes: the profiled types this cluster has (presentGrowTypes); empty
	// until checked, then every request is limited to them.
	growTypes  []string
	mu         sync.RWMutex
	start_time int
	Interval   int
	Tick       int
	State      LLMInferState
	closeSim   bool
	cluster    Cluster
	ea_is_up   atomic.Bool
	legacy     bool
	grow_blk   int
	// growIntentTick is the tick of the last grow request, fill, refusal or
	// reconciliation while grow_blk > 0 (see releasePendingGrows).
	growIntentTick int
	// growRefusedTick is the tick of the last refusal while other requests
	// were still waiting (-1: none since). See the Running grow reconcile.
	growRefusedTick int
	eaapi          *EAClient
	drain          drainSet // nodes asked to release once finished

	workdone             float64
	work2do              float64
	deadline             int     // in Ticks
	penalty              float64 // in cost per work
	latency              float64 // avg request latency
	latencyTarget        float64
	budget               float64 // remaining budget for the run horizon
	initialBudget        float64
	ledger               spendLedger // hard budget limit (budgetlimit.go)
	stats                heldStats
	arrivalRate          float64 // EWMA of work arriving per tick (steady-state demand)
	missPenaltyCoeff     float64
	maxTicks             int // run horizon in ticks (INFER_APP_MAX_TICKS)
	// valueRef (INFER_APP_VALUE, 0 = off): budget-paced bidding. The value of
	// serving comes from valueRef (the service's value over the horizon, the
	// same basis the spot and on-demand limits use) and the budget only caps
	// and paces the spend through the multiplier mu (pace.go).
	valueRef             float64
	paceMu               float64
	paceDebt             float64
	totalSpend           float64
	minNodeCount         int
	history              []tickStats
	historyIdx           int
	runtimeReconfigScale float64
	pricingReconfigScale float64
	reconfig             runtimeReconfigTracker

	totalSLOWindows  int
	failedSLOWindows int
	// score: the fraction of requests served within the latency objective
	// (inferscore.go); observes only.
	score *inferScore

	currFailureRate      float64
	currWithinTargetRate float64

	slo_failed bool
	rng        *rand.Rand
}

func inferMinNodeCount() int {
	// Floor of one replica. Demand is trace-driven (required throughput vs
	// committed throughput, i.e. the Dynamo SLA-planner sizing).
	// Override: INFER_APP_MIN_NODES.
	raw := os.Getenv("INFER_APP_MIN_NODES")
	if raw == "" {
		return 1
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 1 {
		log.Printf("[llminfer_fsm] invalid INFER_APP_MIN_NODES=%q; using default 1", raw)
		return 1
	}
	return parsed
}

// inferMaxTicks is the run horizon (INFER_APP_MAX_TICKS). Infer is a control
// tenant in every figure, so it must stay in the market for the measured
// app's whole horizon: runners set this to the batch deadline plus a margin.
// Default 750 = 720 (batch deadline) + 30.
func inferMaxTicks() int {
	raw := os.Getenv("INFER_APP_MAX_TICKS")
	if raw == "" {
		return 750
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		log.Printf("[llminfer_fsm] invalid INFER_APP_MAX_TICKS=%q; using default 750", raw)
		return 750
	}
	return parsed
}

const inferLatencyTargetTicks = 30.0

// Per-GPU effective inference throughput in WORK UNITS (1 unit = 1e4 tokens,
// see the trace ingestion below) per tick (1 tick = 6 s). Derived from
// published Llama-3.1-8B FP16 vLLM measurements (Microsoft/Azure across-GPU
// study): prefill 22,269 tok/s, decode 6,067
// tok/s. For the Azure code trace mix (ISL~2560, OSL~23) the planner-
// consistent harmonic blend (ISL+OSL)/(ISL/tp + OSL/td) ~= 21,745 tok/s
// = 13.05 units/tick per H100; A100 = 0.40x (published range 0.36-0.44).
// Override: INFER_APP_TPUT_H100 / INFER_APP_TPUT_A100 (units per tick).
var LLMInfer_per_interval_utility = map[string]float64{
	"H100": bidEnvFloat("INFER_APP_TPUT_H100", 13.05),
	"A100": bidEnvFloat("INFER_APP_TPUT_A100", 5.22),
}

func (s *LLMInferSimulator) Get_machtype_work_per_time(machtype string) float64 {
	return LLMInfer_per_interval_utility[machtype]
}

func (s *LLMInferSimulator) Budget_per_deadline() float64 {
	return s.budget
}

func NewLLMInferSimulator(interval int, _legacy bool) *LLMInferSimulator {
	r := newDeterministicRand("infer-app")
	// Planning horizon in ticks over which the backlog must clear. The SLO
	// (TTFT 300 ms / ITL 10 ms) is far below one 6 s tick, so the backlog must
	// clear every tick: latency = 1 -> required throughput = arrival rate,
	// which is the Dynamo SLA-planner sizing. Override: INFER_APP_LATENCY_TICKS.
	lat := bidEnvFloat("INFER_APP_LATENCY_TICKS", 1.0)
	// Comparable budget (paper: 1.3 x solo cost) at the on-demand list of
	// 1.43/node/tick (cluster.json H100): the Azure code trace at its native
	// rate needs 2.49 H100-eq, i.e. 3 whole replicas, for the 750-tick horizon,
	// 1.3 * 1.43 * 3 * 750 = 4183, spent at up to budget/horizon per tick.
	// Override: INFER_APP_BUDGET (the runner derives it from demand_model.py).
	initialBudget := bidEnvFloat("INFER_APP_BUDGET", 4183.0)
	maxTicks := inferMaxTicks()
	return &LLMInferSimulator{
		start_time: r.Intn(5),
		Interval:   interval,
		Tick:       0,                 // every simulation loop, Tick += Interval
		State:      LLMInferStateIdle, // initial state
		closeSim:   false,
		cluster:    Cluster{nodes: make(map[string]NodeInfo)},
		eaapi:      NewEAClient("http://localhost:8080"),
		legacy:     _legacy,
		workdone:   float64(0),
		work2do:    float64(0),
		grow_blk:   int(0),
		growRefusedTick: -1,
		deadline:   bidEnvInt("INFER_APP_DEADLINE", 10+r.Intn(5)),
		// p in v = p + m * (budget per tick) / (required work per tick): 0 --
		// the value of serving comes from the budget alone (ratebid.go).
		penalty:              bidEnvFloat("INFER_APP_SLO_PENALTY", 0.0),
		latency:              lat,
		latencyTarget:        inferLatencyTargetTicks,
		budget:               initialBudget,
		initialBudget:        initialBudget,
		missPenaltyCoeff:     bidEnvFloat("INFER_APP_MISS_PENALTY_COEFF", 1.0),
		maxTicks:             maxTicks,
		valueRef:             max(bidEnvFloat("INFER_APP_VALUE", 0.0), 0.0),
		paceMu:               paceMuStart(max(bidEnvFloat("INFER_APP_VALUE", 0.0), 0.0), initialBudget),
		minNodeCount:         inferMinNodeCount(),
		history:              make([]tickStats, 0, int(inferLatencyTargetTicks)),
		historyIdx:           0,
		runtimeReconfigScale: runtimeReconfigScale(),
		pricingReconfigScale: pricingReconfigScale(),
		reconfig:             newRuntimeReconfigTracker(),
		totalSLOWindows:      0,
		failedSLOWindows:     0,
		score:                newInferScore(int(inferLatencyTargetTicks), maxTicks),
		currFailureRate:      0.0,
		currWithinTargetRate: 1.0,
		slo_failed:           false,
		rng:                  r,
	}
}

func (s *LLMInferSimulator) PrintInfo() {
	fmt.Printf("[LLMInferSimulator]\n"+
		"Start Time : %d\n"+
		"Interval : %d\n"+
		"Tick     : %d\n"+
		"State    : %d\n"+
		"closeSim : %t\n"+
		"ea_is_up : %t\n"+
		"legacy   : %v\n"+
		"work2do  : %f\n"+
		"deadline : %d\n"+
		"penalty  : %f\n"+
		"latency  : %f\n"+
		"latencyTarget : %f\n"+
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
		s.work2do,
		s.deadline,
		s.penalty,
		s.latency,
		s.latencyTarget,
		s.runtimeReconfigScale,
		s.pricingReconfigScale,
		s.budget)
}

func (s *LLMInferSimulator) GetState() LLMInferState {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.State
}

func (s *LLMInferSimulator) listenEvents(url string) error {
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
					s.cluster.nodes[e.Instrument] = d
					s.grow_blk = max(s.grow_blk-1, 0)
					s.growIntentTick = s.Tick
					s.reconfig.start(
						e.Instrument,
						scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: e.Instrument}), s.runtimeReconfigScale),
						"node_added",
					)
					fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
				case "grow.rejected":
					// The market refused the request (FCFS: limit below the
					// posted price); it is no longer pending.
					s.grow_blk = max(s.grow_blk-1, 0)
					s.growIntentTick = s.Tick
					if s.grow_blk > 0 {
						s.growRefusedTick = s.Tick
					}
					log.Printf("[llminfer_fsm] grow refused for %s; grow_blk=%d", e.Instrument, s.grow_blk)
				case "node.removed":
					s.reconfig.end(e.Instrument, "node_removed")
					if _, ok := s.cluster.nodes[e.Instrument]; ok {
						delete(s.cluster.nodes, e.Instrument)
						fmt.Println("removed: ", e.Instrument)
					} else {
						log.Printf("[llminfer_fsm] ignoring duplicate remove for %s", e.Instrument)
					}
				}
				s.mu.Unlock()
			}
		}
		buf.Reset()
	}
	return sc.Err()
}

// inferGrowOrder is the fixed order in which infer requests machine types:
// every profiled type, sorted by name (A100 before H100), the same in every
// arm and every run.
func inferGrowOrder() []string {
	out := make([]string, 0, len(LLMInfer_per_interval_utility))
	for gpu := range LLMInfer_per_interval_utility {
		out = append(out, gpu)
	}
	sort.Strings(out)
	return out
}

// presentGrowTypes keeps the types of inferGrowOrder that the market has a
// book for. If no type can be checked (market unreachable) the full order is
// kept.
func presentGrowTypes(ctx context.Context, api *EAClient) []string {
	out := []string{}
	for _, gpu := range inferGrowOrder() {
		if _, err := readBook(ctx, api, gpu, "Anywhere", ""); err != nil {
			log.Printf("[llminfer_fsm] cluster has no %s (%v): not requested", gpu, err)
			continue
		}
		out = append(out, gpu)
	}
	if len(out) == 0 {
		return inferGrowOrder()
	}
	return out
}

// growOrder is the order of types infer requests: inferGrowOrder limited to
// the types present (growTypes).
func (s *LLMInferSimulator) growOrder() []string {
	if len(s.growTypes) > 0 {
		return s.growTypes
	}
	return inferGrowOrder()
}

func (s *LLMInferSimulator) clusterMustGrow(ctx context.Context) {
	for _, gpu := range s.growOrder() {
		if _, err := s.eaapi.Grow(ctx, gpu, "Anywhere", ""); err != nil {
			log.Fatalf("grow failed: %v", err)
		} else {
			if s.grow_blk == 0 {
				s.growIntentTick = s.Tick
			}
			s.grow_blk = s.grow_blk + 1
		}
		if s.legacy {
			return
		}
	}
}

func (s *LLMInferSimulator) Simulate(ctx context.Context) {
	seekPoint := s.rng.Intn(100) * 100
	tracePath := strings.TrimSpace(os.Getenv("LFC_INFER_TRACE_PATH"))
	traceURL := strings.TrimSpace(os.Getenv("LFC_INFER_TRACE_URL"))
	if traceURL == "" {
		traceURL = "https://azurepublicdatasettraces.blob.core.windows.net/azurellminfererencetrace/AzureLLMInferenceTrace_code_1week.csv"
	}

	var (
		tbl *TG.Table
		err error
	)
	switch {
	case tracePath != "":
		log.Printf("Loading infer trace from local cache: %s", tracePath)
		tbl, err = TG.LoadAzureLLMCSVFromPath(tracePath, seekPoint)
	default:
		log.Printf("Loading infer trace from URL: %s", traceURL)
		tbl, err = TG.LoadAzureLLMCSVFromURL(traceURL, seekPoint)
	}
	if err != nil {
		panic(err)
	}

	row, ok := tbl.ByIdx(0)
	//row, ok := tbl.ByTimestampRaw("2024-05-10 00:00:00.083890+00:00")
	if !ok {
		log.Printf("%t", ok)
	}
	//
	//stamp, _ := time.Parse("2006-01-02 15:04:05.000000-07:00", "2024-05-10 00:00:00.009930+00:00")
	//row2, ok2 := tbl.ByTime(stamp)
	row2, ok2 := tbl.ByIdx(3)
	if !ok2 {
		log.Printf("%t", ok2)
	}

	baseTime := row.Stamp
	log.Printf("row %d (rand+0) ContextTokens %d, Generated Tokens %d", seekPoint, row.ContextTokens, row.GeneratedTokens)
	log.Printf("row %d (rand+3) ContextTokens %d, Generated Tokens %d", seekPoint+3, row2.ContextTokens, row2.GeneratedTokens)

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
	s.growTypes = presentGrowTypes(ctx, s.eaapi)
	tickStart, started := waitForWorkloadStartAt(ctx, appStartDelay("INFER", s.start_time))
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
		switch s.State {
		case LLMInferStateIdle:
		case LLMInferStateRunning:
			// Release pending grows the market no longer holds (lost or refused
			// requests). Reconcile after the timeout, and also on the tick after a refusal
			// that left another request waiting: the waiting request must not
			// hold back a request for the refused type (with nothing waiting,
			// grow_blk is 0 and the grow below re-asks on the next tick anyway).
			reconcile, timedOut, afterRefusal := growReconcileDue(s.grow_blk, s.Tick, s.growIntentTick, s.growRefusedTick)
			if s.grow_blk == 0 {
				s.growRefusedTick = -1
			}
			if reconcile {
				s.growRefusedTick = -1
				if open, err := s.eaapi.OpenBuysByType(ctx); err != nil {
					log.Printf("[llminfer_fsm] open-buys query failed: %v", err)
				} else {
					// Pending = requests the EA really still holds (lost or refused
					// ones are released). If infer is still short, it adds requests
					// for the types it has nothing waiting for, and keeps the ones
					// still waiting: in FCFS a waiting request holds its queue
					// place.
					n := releasePendingGrows(s.grow_blk, sumCounts(open))
					if s.Committed_work_per_time() < s.Required_work_per_time() {
						for _, t := range typesToRequest(s.growOrder(), open) {
							if _, err := s.eaapi.Grow(ctx, t, "Anywhere", ""); err != nil {
								log.Printf("[llminfer_fsm] re-grow %s failed: %v", t, err)
								continue
							}
							n++
							log.Printf("[llminfer_fsm] still short (timed out %v, after refusal %v): requesting %s (open requests kept: %v)", timedOut, afterRefusal, t, open)
						}
					}
					if n != s.grow_blk {
						log.Printf("[llminfer_fsm] pending grows reconciled: grow_blk %d -> %d (EA holds %v)", s.grow_blk, n, open)
						s.grow_blk = n
					}
				}
				s.growIntentTick = s.Tick
			}
			currTput := s.Current_work_per_time()
			committedTput := s.Committed_work_per_time()
			requiredTput := s.Required_work_per_time()
			committedNodeCount := len(s.cluster.nodes) + max(s.grow_blk, 0)
			s.score.serve(s.Tick, currTput)
			// Decrement work to do
			s.work2do = max(s.work2do-currTput, 0)
			// if required tput greater than cluster current tput, then grow
			// Prefill SubCluster
			//fmt.Printf("curr TPUT P: %d, and remain work P: %d and are we blocked? %b\n", currTputP, s.work2doP, s.grow_blkP)
			if !s.reconfig.hasActive() {
				if committedNodeCount < s.minNodeCount {
					s.clusterMustGrow(ctx)
				} else if committedTput < requiredTput && (float64(max(s.grow_blk, 0)) < max(0.0, requiredTput-committedTput)/100.0) {
					s.clusterMustGrow(ctx)
				}
			}
		case LLMInferStateDone:
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "llminfer_fsm", true)
		case LLMInferStateFinished:
			s.drain.shrinkAll(ctx, s.eaapi, s.cluster.nodes, "llminfer_fsm", false) // a node that filled after Done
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
		case LLMInferStateIdle:
			nextState = LLMInferStateRunning
		case LLMInferStateRunning:
			// Serve until the run horizon, or until the budget is exhausted
			// (bankrupt, like batch): the goal fraction so far is reported.
			if s.Tick >= s.maxTicks || s.budget <= 0 {
				nextState = LLMInferStateDone
			}
		case LLMInferStateDone:
			// Score: the fraction of the planned run's requests served within the
			// latency objective (inferscore.go). Requests a run stopped early
			// never read count as missed. The window score is in
			// goal_attainment_windows and the slo_windows_* fields: windows the
			// run never reached count as missed, no window at all scores 0.
			missed := max(0, s.maxTicks-s.Tick)
			windowRate := inferWholeRunRate(s.totalSLOWindows, s.failedSLOWindows, missed)
			s.score.finish(countTraceRequests(tbl, baseTime, row.Stamp, traceStep(), s.Tick, s.score.lastCounted()))
			rate := s.score.rate()
			details := map[string]any{
				"latency_target":            s.latencyTarget,
				"slo_windows_total":         s.totalSLOWindows + missed,
				"slo_windows_served":        s.totalSLOWindows,
				"slo_windows_not_reached":   missed,
				"slo_windows_within_target": s.totalSLOWindows - s.failedSLOWindows,
				"within_target_fraction":    windowRate,
				"goal_attainment_windows":   windowRate,
				"requests_total":            s.score.total,
				"requests_on_time":          s.score.onTime,
				"goal_attainment":           rate,
				"total_spend":               s.totalSpend,
			}
			s.stats.hold(int64(s.start_time), int64(s.Tick), s.workdone, s.score.allOnTime(), rate, details)
			if !s.ledger.exhausted {
				s.stats.flush(&s.ledger)
			}
			nextState = LLMInferStateFinished
		case LLMInferStateFinished:
			nextState = LLMInferStateFinished
		default:
			fmt.Printf("Unknown State %v\n", s.State)
		}

		if s.Tick%1 == 0 {
			log.Printf("In state %d with tick at %d and cluster size at %d\n", s.State, s.Tick, len(s.cluster.nodes))
		}

		//s.deadline -= s.Interval  deadline doesn't change, only the work changes
		// Advance the trace cursor by a fixed window of emulated time per tick
		// (1 tick = 6 s). Override: INFER_APP_TRACE_SEC_PER_TICK.
		nextBaseTime := baseTime.Add(traceStep())
		newReqs := tbl.Between(baseTime, nextBaseTime)
		//log.Printf("WARN | baseTime:%d, nextBaseTime:%d, numNewReqs:%d", baseTime, nextBaseTime, len(newReqs))
		baseTime = nextBaseTime
		if len(newReqs) == 0 {
			baseTime = row.Stamp
		}

		arrived := 0.0
		reqWork := make([]float64, 0, len(newReqs))
		for _, r := range newReqs {
			// Work unit = 1e4 tokens. INFER_APP_RATE_SCALE scales the trace's
			// request rate to the cluster (paper: "scale the request rate to the
			// cluster size") at a fixed ISL/OSL mix -- the principled lever for
			// hitting an exact demand ratio (see demand_model.py, Lever B).
			vP := float64(r.ContextTokens) / 10000.0 * bidEnvFloat("INFER_APP_RATE_SCALE", 1.0)
			vD := float64(r.GeneratedTokens) / 10000.0 * bidEnvFloat("INFER_APP_RATE_SCALE", 1.0)

			arrived += vP + vD
			reqWork = append(reqWork, vP+vD)
		}
		s.score.arrive(s.Tick, reqWork)
		s.work2do += arrived
		// Steady-state demand: an EWMA of the work arriving per tick (the trace
		// has ~200 s bursts, so smooth over ~10 ticks). Required_work_per_time
		// is anchored to this, not to the transient backlog.
		if s.arrivalRate <= 0 {
			s.arrivalRate = arrived
		} else {
			s.arrivalRate = 0.9*s.arrivalRate + 0.1*arrived
		}
		// Shed requests that have already missed the latency target. The SLO
		// check below counts such a window as breached whether the requests are
		// served late or dropped (capacity below the arrival rate breaches it
		// either way), and an unbounded backlog would otherwise make the
		// requirement, the grow logic and the bids meaningless under sustained
		// under-provisioning (every real serving stack times requests out).
		if limit := s.arrivalRate * s.latencyTarget; s.work2do > limit {
			s.work2do = limit
		}
		s.workdone = s.workdone + float64(len(newReqs))
		spendPerInterval := s.Get_instantaneous_spend() * float64(s.Interval)
		log.Printf("[%s] TRACE | CurrClustTput:%.3f CurrClustSpend:%.3f Work2Do:%.3f", time.Now().Format("2006-01-02 15:04:05"),
			s.Current_work_per_time(), spendPerInterval, s.work2do)
		// The budget covers the whole run horizon and is debited per tick, the
		// same accounting as batch (bankruptcy ends the run).
		nextState = s.payTick(spendPerInterval, nextState)

		ts := tickStats{
			arrived:  s.work2do,
			capacity: s.Current_work_per_time(),
		}

		windowSize := int(s.latencyTarget)
		if len(s.history) < windowSize {
			s.history = append(s.history, ts)
		} else {
			s.history[s.historyIdx] = ts
			s.historyIdx = (s.historyIdx + 1) % windowSize
		}

		// check SLO once we have a full window
		if len(s.history) == windowSize {
			var sumCap float64
			var sumArr float64
			sumArr = s.history[s.historyIdx].arrived
			for _, h := range s.history {
				sumCap += h.capacity
			}
			//log.Printf("WARN | sumArrP:%f, sumArrD:%f, sumCapP:%f, sumCapD:%f", sumArrP, sumArrD, sumCapP, sumCapD)

			const eps = 1e-9

			breached := sumArr > sumCap+eps

			if breached {
				log.Printf("WARN | Latency SLO violated (%v) over last %.0fs",
					breached, s.latencyTarget)
				s.slo_failed = true
			}

			// update time-based failure stats for D
			s.totalSLOWindows++
			if breached {
				s.failedSLOWindows++
			}
			s.currFailureRate = float64(s.failedSLOWindows) / float64(s.totalSLOWindows)
			s.currWithinTargetRate = 1.0 - s.currFailureRate

		}

		s.reconfig.tick("completed")
		s.State = nextState
		s.eaapi.StepEA(ctx)
		s.mu.Unlock()
		clock.wait()
		s.Tick += s.Interval
	}
}

// traceStep is the emulated trace time per tick (INFER_APP_TRACE_SEC_PER_TICK).
func traceStep() time.Duration {
	return time.Duration(bidEnvFloat("INFER_APP_TRACE_SEC_PER_TICK", 6.0) * float64(time.Second))
}

func (s *LLMInferSimulator) Stop() {
	s.closeSim = true
}

func (s *LLMInferSimulator) Remaining_budget() float64 {
	return s.budget
}

func (s *LLMInferSimulator) Remaining_work(_ EA.NodeSpec) float64 {
	return s.work2do
}

func (s *LLMInferSimulator) Remaining_time() int {
	return s.deadline
}

func (s *LLMInferSimulator) SLO_penalty() float64 {
	return s.penalty
}

func (s *LLMInferSimulator) SLO_latency() float64 {
	return s.latency
}

func (s *LLMInferSimulator) Is_decode(n EA.NodeSpec) bool {
	return strings.SplitN(n.NodeType, "_", 2)[0] == "A100"
}

// payTick charges one tick against the budget (spendLedger) and returns the
// state to move to: out of budget, infer stops in this tick (Done reports and
// releases the nodes), so no later SLO window is credited.
// growReconcileDue says whether infer re-checks its pending grows this tick:
// when requests are pending and either the oldest intent timed out, or a grow
// was refused on an earlier tick while another request stayed waiting.
func growReconcileDue(growBlk, tick, intentTick, refusedTick int) (due, timedOut, afterRefusal bool) {
	timedOut = tick-intentTick > pendingGrowTimeoutTicks
	afterRefusal = refusedTick >= 0 && tick > refusedTick
	return growBlk > 0 && (timedOut || afterRefusal), timedOut, afterRefusal
}

// inferWholeRunRate is the fraction of the run's latency windows met: windows
// served within target over all windows the full run would have had (served +
// not reached). No windows at all scores 0.
func inferWholeRunRate(served, failed, notReached int) float64 {
	total := served + max(notReached, 0)
	if total <= 0 {
		return 0
	}
	return float64(served-failed) / float64(total)
}

func (s *LLMInferSimulator) payTick(spend float64, next LLMInferState) LLMInferState {
	s.ledger.noteDrain(s.Tick, len(s.cluster.nodes))
	paid := s.ledger.charge(spend, s.initialBudget, s.Tick, "llminfer_fsm")
	s.budget -= paid
	s.totalSpend += paid
	s.updatePace(paid)
	if s.ledger.exhausted && (next == LLMInferStateRunning || next == LLMInferStateIdle) {
		next = LLMInferStateDone
	}
	return next
}

func (s *LLMInferSimulator) Get_instantaneous_spend() float64 {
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

func (s *LLMInferSimulator) Current_work_per_time() float64 {
	if s.reconfig.hasActive() {
		return 0.0
	}
	return s.Committed_work_per_time()
}

// Required_work_per_time is the throughput that meets the SLO: serve the
// steady-state arrival rate AND drain the current backlog within the latency
// target window -- which is exactly what the SLO check below measures (the
// backlog present now must be served within latencyTarget ticks).
func (s *LLMInferSimulator) Required_work_per_time() float64 {
	drain := max(s.latencyTarget, 1.0)
	backlog := max(0.0, s.work2do-s.arrivalRate)
	return s.arrivalRate + backlog/drain
}

// Value_per_work is infer's value of one unit of work, from its budget: the
// remaining budget spread over the remaining horizon is what it can spend per
// tick, and the arrival rate is the work per tick the service exists to do,
// so v = p + m * (B_rem / T_rem) / arrivalRate (defaults p = 0, m = 1). It is
// deliberately NOT divided by the required throughput: the backlog enters
// through Useful_rate, so a replica is worth MORE when the service is behind
// (up to v x its throughput), never less. See ratebid.go.
func (s *LLMInferSimulator) Value_per_work() float64 {
	if s.arrivalRate <= 0 {
		return s.penalty
	}
	// Spend rate: the remaining budget over the remaining horizon, but never
	// more than the planned rate (initial budget over the whole horizon).
	if s.pacing() {
		return s.penalty + s.missPenaltyCoeff*s.valueRef/float64(max(s.maxTicks, 1))/s.arrivalRate/(1.0+s.paceMu)
	}
	perTick := min(max(s.budget, 0.0)/float64(max(s.maxTicks-s.Tick, 1)), s.plannedSpendPerTick())
	return s.penalty + s.missPenaltyCoeff*perTick/s.arrivalRate
}

// Useful_rate is the throughput (work per tick) replica n adds toward the
// required throughput (GROW), or the shortfall its removal would open
// (SHRINK), net of the cold-start stall: serving stops for Cold_start_time
// ticks whenever a replica is added (Current_work_per_time is 0 while any
// node reconfigures), which wastes cold x (committed + node rate) work,
// amortised over the remaining horizon. Capacity beyond the requirement is
// worth nothing (do not buy it); a replica whose loss opens no shortfall is
// asked at the floor (the last replica is protected separately).
// plannedSpendPerTick is the budget's planned spend rate: initial budget over
// the run horizon (the budget is sized for the whole horizon).
func (s *LLMInferSimulator) plannedSpendPerTick() float64 {
	return max(s.initialBudget, 0.0) / float64(max(s.maxTicks, 1))
}

func (s *LLMInferSimulator) Useful_rate(n EA.NodeSpec, gs string) float64 {
	horizon := float64(max(s.maxTicks-s.Tick, 1))
	committed := s.Committed_work_per_time()
	required := s.Required_work_per_time()
	nodeRate := s.Get_machtype_work_per_time(machTypeOf(n.NodeType))
	if nodeRate <= 0 {
		return 0.0
	}
	// A stall cannot last past the end of the run.
	cold := min(s.Cold_start_time(n)*s.PricingReconfigScale(), horizon)
	switch gs {
	case "GROW":
		closed := min(nodeRate, max(0.0, required-committed))
		if closed <= 0 {
			return 0.0
		}
		return max(0.0, closed-cold*(committed+nodeRate)/horizon)
	case "SHRINK":
		opened := max(0.0, required-(committed-nodeRate)) - max(0.0, required-committed)
		if opened <= 0 {
			return 0.0
		}
		return opened + cold*committed/horizon
	}
	return 0.0
}

// Static_limit is the per-tick rate a NON-price-aware infer tenant will pay for
// one replica of n: the on-demand and spot limit strategies in cmd/infer-app.
// It is the counterpart of BatchSLOSimulator.Static_limit -- the tenant's whole
// budget spread over its whole horizon, divided by the throughput the service
// exists to deliver, times the throughput this replica adds, net of its cold
// start. It depends on the arrival rate because that is what the service is
// SIZED for, but on nothing the market does and nothing about the tenant's own
// progress or remaining budget, which is what makes it a fixed limit: it never
// chases the price the way Value_per_work x Useful_rate does.
//
// Zero until the first arrival has been observed (the rate EWMA is seeded from
// the trace, so this resolves within a tick or two and the tenant simply bids
// the floor until then).
func (s *LLMInferSimulator) Static_limit(n EA.NodeSpec) float64 {
	nodeRate := s.Get_machtype_work_per_time(machTypeOf(n.NodeType))
	if nodeRate <= 0 || s.arrivalRate <= 0 {
		return 0.0
	}
	horizon := float64(max(s.maxTicks, 1))
	cold := s.Cold_start_time(n) * s.PricingReconfigScale()
	perTick := max(s.initialBudget, 0.0) / horizon
	v := s.penalty + s.missPenaltyCoeff*perTick/s.arrivalRate
	// capacity beyond the arrival rate is worth nothing, and the cold start is
	// idle capacity amortised over the horizon (same shape as Useful_rate GROW)
	closed := max(0.0, min(nodeRate, s.arrivalRate)-cold*nodeRate/horizon)
	if closed <= 0 {
		return 0.0
	}
	return v * closed
}

func (s *LLMInferSimulator) Committed_work_per_time() float64 {
	curr_cluster_tput := float64(0.0)
	for _, k := range sortedNodeNames(s.cluster.nodes) {
		kmtype := strings.SplitN(k, "_", 2)[0]
		curr_cluster_tput += s.Get_machtype_work_per_time(kmtype)
	}
	return curr_cluster_tput
}

func (s *LLMInferSimulator) PricingReconfigScale() float64 {
	return s.pricingReconfigScale
}

// NodeStarting: the node is in its cold start.
func (s *LLMInferSimulator) NodeStarting(n EA.NodeSpec) bool {
	return s.reconfig.contains(n.NodeType)
}

func (s *LLMInferSimulator) NodePricingProtected(n EA.NodeSpec) bool {
	if s.pacing() {
		// Budget-paced: the last replica is held at any rent only while money
		// is not scarce (mu = 0); otherwise it is asked at its value like any
		// other node and sold when the rent exceeds it.
		return s.NodeStarting(n) || (len(s.cluster.nodes) <= s.minNodeCount && s.paceMu <= 0)
	}
	return s.NodeStarting(n) || len(s.cluster.nodes) <= s.minNodeCount
}

// Profiling Results
// These can be read in from a CSV but for random, they are random.
func (s *LLMInferSimulator) Profiled_marginal_util_availability(_ EA.NodeSpec, _ string) (float64, float64) {
	return s.rng.Float64() * 3, s.rng.Float64() * 3
}

// GROW: Cost of cluster(add machine) divided by cost of cluster(current).
// SHRINK: Cost of cluster(current) divided by cost of cluster(remove machine).
func (s *LLMInferSimulator) Profiled_marginal_util_tput(n EA.NodeSpec, gs string) (float64, float64) {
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

func (s *LLMInferSimulator) Time_till_next_checkpoint(_ EA.NodeSpec) float64 {
	// TODO: check when this node can be loaded with next checkpoint state
	return s.rng.Float64() * 100
}

func (s *LLMInferSimulator) Time_since_last_checkpoint(_ EA.NodeSpec) float64 {
	// TODO: check when last checkpoint was done ON THIS NODE
	return s.rng.Float64() * 100
}

// Redundancy Helpers

// If true, we have enough replicas that a scale-up/scale-down has no immediate effect on our end-to-end metrics
func (s *LLMInferSimulator) In_redundant_buffer_zone(_ EA.NodeSpec) bool {
	// TODO: check whether there exist other nodes of this categorization
	return s.rng.Intn(2) == 0
}

// General Helpers

// Cold_start_time is the cost of bringing a new inference replica up (model
// load + warm-up): ~60 s (ServerlessLLM) at 1 tick = 6 s -> 10 ticks.
func (s *LLMInferSimulator) Cold_start_time(_ EA.NodeSpec) float64 {
	return 10
}

// Hold_ticks is how long infer plans to hold a replica it takes at a posted
// price (FCFS arms): the service runs to the end of the horizon.
func (s *LLMInferSimulator) Hold_ticks(_ EA.NodeSpec) int {
	return max(s.maxTicks-s.Tick, 1)
}

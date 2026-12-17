package fsms

import (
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
	mu         sync.RWMutex
	start_time int
	Interval   int
	Tick       int
	State      LLMInferState
	closeSim   bool
	cluster    Cluster
	ea_is_up   bool
	legacy     bool
	grow_blk   int
	eaapi      *EAClient

	workdone             float64
	work2do              float64
	deadline             int     // in Ticks
	penalty              float64 // in cost per work
	latency              float64 // avg request latency
	latencyTarget        float64
	budget               float64
	minNodeCount         int
	history              []tickStats
	historyIdx           int
	runtimeReconfigScale float64
	pricingReconfigScale float64
	reconfig             runtimeReconfigTracker

	totalSLOWindows  int
	failedSLOWindows int

	currFailureRate      float64
	currWithinTargetRate float64

	slo_failed     bool
	rng            *rand.Rand
	externalPolicy bool
	policyEvents   chan struct{}
}

func inferMinNodeCount() int {
	raw := os.Getenv("INFER_APP_MIN_NODES")
	if raw == "" {
		return 4
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed < 1 {
		log.Printf("[llminfer_fsm] invalid INFER_APP_MIN_NODES=%q; using default 4", raw)
		return 4
	}
	return parsed
}

const inferLatencyTargetTicks = 30.0

var LLMInfer_per_interval_utility = map[string]float64{
	"H100": 150.0,
	"A100": 100.0,
}

func (s *LLMInferSimulator) Get_machtype_work_per_time(machtype string) float64 {
	return LLMInfer_per_interval_utility[machtype]
}

func (s *LLMInferSimulator) Budget_per_deadline() float64 {
	return s.budget
}

func NewLLMInferSimulator(interval int, _legacy bool) *LLMInferSimulator {
	r := newDeterministicRand("infer-app")
	lat := (r.Float64() * 10) + 20
	return &LLMInferSimulator{
		start_time:           r.Intn(5),
		Interval:             interval,
		Tick:                 0,                 // every simulation loop, Tick += Interval
		State:                LLMInferStateIdle, // initial state
		closeSim:             false,
		cluster:              Cluster{nodes: make(map[string]NodeInfo)},
		eaapi:                NewEAClient("http://localhost:8080"),
		legacy:               _legacy,
		workdone:             float64(0),
		work2do:              float64(0),
		grow_blk:             int(0),
		deadline:             10 + r.Intn(5),
		penalty:              r.Float64()/10 + 0.5,
		latency:              lat,
		latencyTarget:        inferLatencyTargetTicks,
		budget:               1000.0 + float64(r.Intn(10)),
		minNodeCount:         inferMinNodeCount(),
		history:              make([]tickStats, 0, int(inferLatencyTargetTicks)),
		historyIdx:           0,
		runtimeReconfigScale: runtimeReconfigScale(),
		pricingReconfigScale: pricingReconfigScale(),
		reconfig:             newRuntimeReconfigTracker(),
		totalSLOWindows:      0,
		failedSLOWindows:     0,
		currFailureRate:      0.0,
		currWithinTargetRate: 1.0,
		slo_failed:           false,
		rng:                  r,
		policyEvents:         make(chan struct{}, 1),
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
		s.ea_is_up,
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
					s.cluster.nodes[e.Instrument] = d
					s.grow_blk = s.grow_blk - 1
					s.reconfig.start(
						e.Instrument,
						scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: e.Instrument}), s.runtimeReconfigScale),
						"node_added",
					)
					fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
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

func (s *LLMInferSimulator) clusterMustGrow(ctx context.Context) {
	type pair struct {
		gpu  string
		util float64
	}

	// Convert map to slice
	sorted := make([]pair, 0, len(per_interval_utility))
	for gpu, util := range LLMInfer_per_interval_utility {
		sorted = append(sorted, pair{gpu, util})
	}

	gpus := make([]string, 0, len(sorted))
	for _, p := range sorted {
		gpus = append(gpus, p.gpu)
	}

	for _, gpu := range gpus {
		if _, err := s.eaapi.Grow(ctx, gpu, "Anywhere", ""); err != nil {
			log.Fatalf("grow failed: %v", err)
		} else {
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

	s.ea_is_up = false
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
	for !s.ea_is_up {
	}
	for !s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
		s.mu.Lock()
		switch s.State {
		case LLMInferStateIdle:
			time.Sleep(time.Duration(s.start_time) * time.Second)
		case LLMInferStateRunning:
			currTput := s.Current_work_per_time()
			committedTput := s.Committed_work_per_time()
			requiredTput := s.Required_work_per_time()
			committedNodeCount := len(s.cluster.nodes) + max(s.grow_blk, 0)
			// Decrement work to do
			s.work2do = max(s.work2do-currTput, 0)
			// if required tput greater than cluster current tput, then grow
			// Prefill SubCluster
			//fmt.Printf("curr TPUT P: %d, and remain work P: %d and are we blocked? %b\n", currTputP, s.work2doP, s.grow_blkP)
			if !s.externalPolicy && !s.reconfig.hasActive() {
				if committedNodeCount < s.minNodeCount {
					s.clusterMustGrow(ctx)
				} else if committedTput < requiredTput && (float64(max(s.grow_blk, 0)) < max(0.0, requiredTput-committedTput)/100.0) {
					s.clusterMustGrow(ctx)
				}
			}
			time.Sleep(250 * time.Millisecond)
		case LLMInferStateDone:
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			if len(s.cluster.nodes) != 0 {
				for k, _ := range s.cluster.nodes {
					log.Printf("[llminfer_fsm] shrinking node: %s", k)

					if _, err := s.eaapi.Shrink(ctx, k); err != nil {
						log.Fatalf("shrink failed: %v", err)
					}
				}
			}
		case LLMInferStateFinished:
			// if so and so, then shrink
			if len(s.cluster.nodes) == 0 {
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
			if s.Tick >= 100 {
				nextState = LLMInferStateDone
			}
		case LLMInferStateDone:
			rate := s.currWithinTargetRate
			if s.totalSLOWindows == 0 {
				rate = 1.0
			}
			PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), s.workdone, !s.slo_failed, rate, map[string]any{
				"latency_target":            s.latencyTarget,
				"slo_windows_total":         s.totalSLOWindows,
				"slo_windows_within_target": s.totalSLOWindows - s.failedSLOWindows,
				"within_target_fraction":    rate,
			})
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
		//s.budget -= s.Get_instantaneous_spend()*float64(s.Interval) budget is fixed per unit time
		nextBaseTime := baseTime.Add(time.Duration(s.Tick) * time.Second)
		newReqs := tbl.Between(baseTime, nextBaseTime)
		//log.Printf("WARN | baseTime:%d, nextBaseTime:%d, numNewReqs:%d", baseTime, nextBaseTime, len(newReqs))
		baseTime = nextBaseTime
		if len(newReqs) == 0 {
			baseTime = row.Stamp
		}

		for _, r := range newReqs {
			vP := float64(r.ContextTokens) / 10000.0
			vD := float64(r.GeneratedTokens) / 10000.0

			s.work2do += vP + vD
		}
		s.workdone = s.workdone + float64(len(newReqs))
		spendPerInterval := s.Get_instantaneous_spend() * float64(s.Interval)
		log.Printf("[%s] TRACE | CurrClustTput:%.3f CurrClustSpend:%.3f Work2Do:%.3f", time.Now().Format("2006-01-02 15:04:05"),
			s.Current_work_per_time(), spendPerInterval, s.work2do)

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
		s.mu.Unlock()
		time.Sleep(simTick)
		s.mu.Lock()
		s.Tick += s.Interval
		s.mu.Unlock()
		s.signalPolicyEvent()
	}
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

func (s *LLMInferSimulator) Required_work_per_time() float64 {
	latency := s.SLO_latency()
	if latency <= 0 {
		return 0.0
	}
	return s.work2do / latency
}

func (s *LLMInferSimulator) Committed_work_per_time() float64 {
	curr_cluster_tput := float64(0.0)
	for k, _ := range s.cluster.nodes {
		kmtype := strings.SplitN(k, "_", 2)[0]
		curr_cluster_tput += s.Get_machtype_work_per_time(kmtype)
	}
	return curr_cluster_tput
}

func (s *LLMInferSimulator) PricingReconfigScale() float64 {
	return s.pricingReconfigScale
}

func (s *LLMInferSimulator) NodePricingProtected(n EA.NodeSpec) bool {
	return s.reconfig.contains(n.NodeType) || len(s.cluster.nodes) <= s.minNodeCount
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

func (s *LLMInferSimulator) Cold_start_time(_ EA.NodeSpec) float64 {
	return 0.05
}

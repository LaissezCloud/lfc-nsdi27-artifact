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
	"sort"
	"strings"
	"sync"
	"time"
)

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

type FTTrainSimulator struct {
	mu                    sync.RWMutex
	start_time            int
	Interval              int
	Tick                  int
	State                 FTTrainState
	closeSim              bool
	cluster               Cluster
	ea_is_up              bool
	grow_blk              int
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

	workPepo      float64 // work to do per epoch
	work2do       float64 // work to do live
	totalWork     float64 // cumulative work completed across all epochs
	epochProgress float64
	budget        float64 // budget (per tick) live
	budgPepo      float64 // budget (per tick) per epoch
	epochs        int     // number of epochs to run for
	chkpFreq      int     // number of epochs to run for
	// targetTput is currently planner metadata only. To make it affect bids, we would
	// need a monetary penalty model for falling below target throughput.
	targetTput      float64
	rng             *rand.Rand
	externalPolicy  bool
	externalPlanAck bool
	policyEvents    chan struct{}
}

var FTTrain_per_interval_tput = map[string]float64{
	"H100": 1.0,
	"A100": 0.8,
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

type trainGrowCandidate struct {
	spec     EA.NodeSpec
	book     EA.OrderBook
	price    float64
	strength int
}

func (s *FTTrainSimulator) Get_machtype_work_per_time(machtype string) float64 {
	return FTTrain_per_interval_tput[machtype]
}

func (s *FTTrainSimulator) availableCataloguedTypes(ctx context.Context) []string {
	available := make([]string, 0, len(FTTrain_per_interval_cost))
	for mach := range FTTrain_per_interval_cost {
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
	var machbook OrderBook
	for _, mach := range machineTypes {
		machbookBytes, err := s.eaapi.GetBooks(ctx, mach, "Anywhere", "")
		if err != nil {
			log.Printf("[fttrain_fsm] GetBooks failed for %s: %v", mach, err)
			continue
		}
		if err = json.Unmarshal(machbookBytes, &machbook); err != nil {
			log.Printf("[fttrain_fsm] ignoring malformed order book for %s: %v", mach, err)
			continue
		}
		if checkpoint {
			fmt.Printf("Got chkpt machbook: %v\n", machbook)
		} else {
			fmt.Printf("Got machbook: %v\n", machbook)
		}
		goingPrice := machbook.BestBid
		if goingPrice == -1 {
			goingPrice = machbook.BestAsk
		}
		FTTrain_per_interval_cost[mach] = goingPrice
	}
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
		ea_is_up:              false,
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
		workPepo:              float64(r.Intn(10)) + 1.0,
		work2do:               float64(0.0),
		totalWork:             float64(0.0),
		epochProgress:         float64(0.0),
		budget:                float64(0.0),
		budgPepo:              float64(200),
		epochs:                20,
		chkpFreq:              1, // checkpoint every epoch
		targetTput:            float64(r.Intn(5)) + 3.0,
		rng:                   r,
		policyEvents:          make(chan struct{}, 1),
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
		s.ea_is_up,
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

func trainLocalityMultiplier(locality string) float64 {
	switch locality {
	case trainLocalitySameNUMA:
		return 2.0
	case trainLocalitySameSocket:
		return 1.6
	case trainLocalityScaleUp:
		return 1.5
	case trainLocalityScaleOut:
		return 1.2
	default:
		return 1.0
	}
}

func trainNodeRelation(a, b NodeInfo) string {
	switch {
	case a.NumaID == b.NumaID:
		return trainLocalitySameNUMA
	case a.SocketID == b.SocketID:
		return trainLocalitySameSocket
	case a.ScaleUpID == b.ScaleUpID:
		return trainLocalityScaleUp
	case a.ScaleOutID == b.ScaleOutID:
		return trainLocalityScaleOut
	default:
		return trainLocalityAnywhere
	}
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
	for name, info := range nodes {
		best := 1.0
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

func (s *FTTrainSimulator) clusterThroughputFromNodeMap(nodes map[string]NodeInfo) float64 {
	if !s.topologyAware {
		total := 0.0
		for name := range nodes {
			total += s.Get_machtype_work_per_time(nodeBaseType(name))
		}
		return total
	}
	return s.effectiveClusterThroughput(nodes)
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

func (s *FTTrainSimulator) deployedWorkPerTime() float64 {
	return s.clusterThroughputFromNodeMap(s.currentDeployedNodeMap())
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
		ticks := scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: machine}), s.runtimeReconfigScale)
		if ticks <= 0 {
			delete(s.pendingIntegration, machine)
			continue
		}
		if s.reconfig.start(machine, ticks, reason) {
			delete(s.pendingIntegration, machine)
		}
	}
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
	// Keep the surviving deployed set intact while we are trying to recover the
	// next viable epoch. Otherwise the EA can auto-sell the last productive node
	// immediately after an active-epoch loss, which collapses train baselines into
	// endless grow/reconfig churn with zero throughput.
	if s.epochRestartRequested || s.checkpointDue {
		_, ok := s.deployedNodes[n.NodeType]
		return ok
	}
	machtype := nodeBaseType(n.NodeType)
	if machtype != "" {
		clusterCounts := countNodeTypes(s.cluster.nodes)
		desiredCount := s.desiredCountForType(machtype)
		if desiredCount > 0 && clusterCounts[machtype] <= desiredCount {
			return true
		}
	}
	return false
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
					fmt.Printf("Adding Node %s with Locality: %s relative to %s\n", e.Instrument, e.Locality, e.RelativeTo)
					d := s.buildNodeInfoForEvent(e.Locality, e.RelativeTo)
					s.cluster.nodes[e.Instrument] = d
					s.grow_blk = s.grow_blk - 1
					if s.State == FTTrainStateRunning {
						s.startTrainReconfig(e.Instrument, "node_added")
					} else {
						s.reconfig.start(
							e.Instrument,
							scaledReconfigTicks(s.Cold_start_time(EA.NodeSpec{NodeType: e.Instrument}), s.runtimeReconfigScale),
							"node_added",
						)
					}
					fmt.Printf("added: %s, scale_out: %d, scale_up: %d, socket: %d, numa: %d\n", e.Instrument, d.ScaleOutID, d.ScaleUpID, d.SocketID, d.NumaID)
					s.debugTrainStateLocked("node_added")
				case "node.removed":
					s.reconfig.end(e.Instrument, "node_removed")
					delete(s.pendingIntegration, e.Instrument)
					if _, ok := s.cluster.nodes[e.Instrument]; ok {
						s.handleActiveEpochNodeLoss(e.Instrument)
						delete(s.cluster.nodes, e.Instrument)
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

func (s *FTTrainSimulator) loadGrowBook(ctx context.Context, spec EA.NodeSpec) (EA.OrderBook, error) {
	var book EA.OrderBook
	body, err := s.eaapi.GetBooks(ctx, spec.NodeType, spec.Locality, spec.RelTo)
	if err != nil {
		return book, err
	}
	if err := json.Unmarshal(body, &book); err != nil {
		return book, err
	}
	return book, nil
}

func (s *FTTrainSimulator) selectGrowSpec(ctx context.Context, nodeType string) (EA.NodeSpec, error) {
	candidates := s.candidateGrowSpecs(nodeType)
	grouped := make(map[string][]trainGrowCandidate)
	var lastErr error
	for _, spec := range candidates {
		book, err := s.loadGrowBook(ctx, spec)
		if err != nil {
			lastErr = err
			continue
		}
		grouped[spec.Locality] = append(grouped[spec.Locality], trainGrowCandidate{
			spec:     spec,
			book:     book,
			price:    s.CalcNodePrice(spec, book, "GROW"),
			strength: trainLocalityStrength(spec.Locality),
		})
	}

	localityOrder := []string{
		trainLocalitySameNUMA,
		trainLocalitySameSocket,
		trainLocalityScaleUp,
		trainLocalityScaleOut,
		trainLocalityAnywhere,
	}
	var fallback *trainGrowCandidate
	for _, locality := range localityOrder {
		cands := grouped[locality]
		if len(cands) == 0 {
			continue
		}
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].price != cands[j].price {
				return cands[i].price > cands[j].price
			}
			return cands[i].spec.RelTo < cands[j].spec.RelTo
		})
		best := cands[0]
		if locality == trainLocalityAnywhere {
			fallback = &best
			break
		}
		askPrice, hasSupply := growBookAskPrice(best.book)
		if !hasSupply {
			log.Printf("[fttrain_fsm] skipping grow locality without supply nodeType=%s locality=%s relTo=%s price=%.3f bestBid=%.3f bestAsk=%.3f",
				best.spec.NodeType, best.spec.Locality, best.spec.RelTo, best.price, best.book.BestBid, best.book.BestAsk)
			continue
		}
		if best.price >= askPrice {
			log.Printf("[fttrain_fsm] selected grow spec nodeType=%s locality=%s relTo=%s price=%.3f market=%.3f bestBid=%.3f bestAsk=%.3f",
				best.spec.NodeType, best.spec.Locality, best.spec.RelTo, best.price, askPrice, best.book.BestBid, best.book.BestAsk)
			return best.spec, nil
		}
	}
	if fallback != nil {
		best := *fallback
		log.Printf("[fttrain_fsm] selected grow spec nodeType=%s locality=%s relTo=%s price=%.3f market=%.3f bestBid=%.3f bestAsk=%.3f",
			best.spec.NodeType, best.spec.Locality, best.spec.RelTo, best.price, marketPriceFromBook(best.book), best.book.BestBid, best.book.BestAsk)
		return best.spec, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no viable locality candidates for %s", nodeType)
	}
	return EA.NodeSpec{}, lastErr
}

func (s *FTTrainSimulator) clusterMustGrow(ctx context.Context) {
	type pair struct {
		gpu  string
		util float64
	}

	// Convert map to slice
	sorted := make([]pair, 0, len(per_interval_utility))
	for gpu, util := range FTTrain_per_interval_tput {
		sorted = append(sorted, pair{gpu, util})
	}

	gpus := make([]string, 0, len(sorted))
	for _, p := range sorted {
		gpus = append(gpus, p.gpu)
	}

	for _, gpu := range gpus {
		spec, err := s.selectGrowSpec(ctx, gpu)
		if err != nil {
			log.Printf("[fttrain_fsm] grow selection failed for %s: %v", gpu, err)
			continue
		}
		if _, err := s.eaapi.Grow(ctx, spec.NodeType, spec.Locality, spec.RelTo); err != nil {
			log.Fatalf("grow failed: %v", err)
		} else {
			s.grow_blk = s.grow_blk + 1
		}
	}
}

func (s *FTTrainSimulator) Simulate(ctx context.Context) {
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
	var targClust = []string{}
	var targClustTput = float64(0.0)
	availableTypes := s.availableCataloguedTypes(ctx)
	if len(availableTypes) == 0 {
		log.Fatal("[fttrain_fsm] no catalogued machine types are available in the market")
	}
	for !s.closeSim {
		// Current State Work
		// Mostly autoscaling logic
		// May include metadata such as current state/workload/%of_epoch in the grow-shrink signal
		s.mu.Lock()
		switch s.State {
		case FTTrainStateIdle:
			s.work2do = s.workPepo
			s.budget = s.budgPepo
			if !s.externalPolicy {
				s.refreshDiscoveredCosts(ctx, availableTypes, false)
			}
			availableTput := make(map[string]float64, len(availableTypes))
			availableCost := make(map[string]float64, len(availableTypes))
			for _, mach := range availableTypes {
				availableTput[mach] = FTTrain_per_interval_tput[mach]
				availableCost[mach] = FTTrain_per_interval_cost[mach]
			}
			// [Planner] Calculate target cluster
			if !s.externalPolicy {
				targClust, targClustTput, _, _ = SelectByBudget(availableTput, availableCost, s.budgPepo, 3)
				s.setDesiredTypeCounts(targClust)
			}
			fmt.Printf("Got targClust: %s with tput: %f\n", targClust, targClustTput)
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
			if !s.externalPolicy && !s.reconfig.hasActive() {
				s.adjust_till_targClust(ctx, targClust)
			}
			// if not at target cluster, then grow
		case FTTrainStateCheckpointing:
			s.externalPlanAck = false
			if !s.externalPolicy {
				s.refreshDiscoveredCosts(ctx, availableTypes, true)
			}
			availableTput := make(map[string]float64, len(availableTypes))
			availableCost := make(map[string]float64, len(availableTypes))
			for _, mach := range availableTypes {
				availableTput[mach] = FTTrain_per_interval_tput[mach]
				availableCost[mach] = FTTrain_per_interval_cost[mach]
			}
			// [Planner] Calculate target cluster
			if !s.externalPolicy {
				targClust, targClustTput, _, _ = SelectByBudget(availableTput, availableCost, s.budgPepo, 3)
				s.setDesiredTypeCounts(targClust)
			}
			s.checkpointDue = false
		case FTTrainStateReconfiguring:
			s.activatePendingIntegrations("checkpoint")
			if s.externalPolicy {
				s.reconfigInProg = !s.externalPlanAck || s.reconfig.hasActive() || len(s.pendingIntegration) > 0
			} else {
				s.reconfigInProg = s.adjust_till_targClust(ctx, targClust) || s.reconfig.hasActive() || len(s.pendingIntegration) > 0
			}
			if !s.reconfigInProg {
				s.promoteCurrentClusterToDeployed("checkpoint_complete")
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
			PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), s.totalWork, train_done, throughput, map[string]any{
				"achieved_throughput": throughput,
			})
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			if len(s.cluster.nodes) != 0 {
				for k, _ := range s.cluster.nodes {
					log.Printf("[fttrain_fsm] shrinking node: %s", k)

					if _, err := s.eaapi.Shrink(ctx, k); err != nil {
						log.Fatalf("shrink failed: %v", err)
					}
				}
			}
		case FTTrainStateTimedOut:
			if len(s.cluster.nodes) != 0 {
				s.debugTrainStateLocked("timedout_before_shrink")
			}
			throughput := 0.0
			if s.Tick > 0 {
				throughput = s.totalWork / float64(s.Tick)
			}
			PrintJobStatsWithDetails(int64(s.start_time), int64(s.Tick), s.totalWork, false, throughput, map[string]any{
				"achieved_throughput": throughput,
				"timed_out":           true,
			})
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			time.Sleep(3 * time.Second)
			if len(s.cluster.nodes) != 0 {
				for k := range s.cluster.nodes {
					log.Printf("[fttrain_fsm] shrinking node: %s", k)
					if _, err := s.eaapi.Shrink(ctx, k); err != nil {
						log.Fatalf("shrink failed: %v", err)
					}
				}
			}
		case FTTrainStateFinished:
			// if so and so, then shrink
			if len(s.cluster.nodes) != 0 && s.Tick%10 == 0 {
				s.debugTrainStateLocked("finished_waiting_for_cluster_drain")
			}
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
		case FTTrainStateIdle:
			time.Sleep(time.Duration(s.start_time) * time.Second)
			nextState = FTTrainStateCheckpointing
		case FTTrainStateRunning:
			if s.epochs <= 0 {
				nextState = FTTrainStateDone
			} else if s.Tick >= 200 {
				nextState = FTTrainStateTimedOut
			} else if s.epochRestartRequested {
				nextState = FTTrainStateCheckpointing
			} else if s.checkpointDue && ((s.epochs % s.chkpFreq) == 0) {
				nextState = FTTrainStateCheckpointing
			} else if s.Current_work_per_time() == 0 {
				nextState = FTTrainStateCheckpointing
			}
		case FTTrainStateCheckpointing:
			_ = targClustTput
			nextState = FTTrainStateReconfiguring
		case FTTrainStateReconfiguring:
			// if reconfigure done
			if s.Tick >= 200 {
				nextState = FTTrainStateTimedOut
			}
			if s.reconfigInProg == false {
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

func (s *FTTrainSimulator) Stop() {
	s.closeSim = true
}

func (s *FTTrainSimulator) adjust_till_targClust(ctx context.Context, targClust []string) bool {
	targClust = append([]string(nil), targClust...)
	toShrink := []string{}
	fmt.Printf("START ADJ b4 check where targClust is : %s and toShrink is %s\n", targClust, toShrink)
	for node, _ := range s.cluster.nodes {
		var keep4targ = false
		kmtype := strings.SplitN(node, "_", 2)[0]
		for i, s := range targClust {
			if s == kmtype {
				targClust = append(targClust[:i], targClust[i+1:]...)
				keep4targ = true
			}
			if keep4targ {
				break
			}
		}
		if !keep4targ {
			toShrink = append(toShrink, node)
		}
	}
	fmt.Printf("IN ADJUST b4 check where targClust is : %s and toShrink is %s\n", targClust, toShrink)
	if (len(toShrink) == 0) && (len(targClust) == 0) && !s.shrk_blk && s.grow_blk == 0 {
		return false
	}
	// Do not release currently held train capacity while we still have outstanding grow
	// intent. We only shrink after growth has settled or when no replacement capacity is
	// still being pursued.
	canShrink := s.grow_blk == 0 && len(targClust) == 0
	for _, shrinker := range toShrink {
		if s.shrk_blk == false && canShrink {
			fmt.Printf("CALLING SHRINK IN ADJUST for %s\n", shrinker)
			if _, err := s.eaapi.CancelOpenOrders(ctx); err != nil {
				log.Fatalf("COO failed: %v", err)
			}
			if _, err := s.eaapi.Shrink(ctx, shrinker); err != nil {
				log.Fatalf("shrink failed: %v", err)
			} else {
				s.shrk_blk = true
			}
		}
	}
	if s.grow_blk == 0 {
		for _, grower := range targClust {
			fmt.Printf("CALLING GROW IN ADJUST for %s\n", grower)
			spec, err := s.selectGrowSpec(ctx, grower)
			if err != nil {
				log.Fatalf("grow selection failed: %v", err)
			}
			if _, err := s.eaapi.Grow(ctx, spec.NodeType, spec.Locality, spec.RelTo); err != nil {
				log.Fatalf("grow failed: %v", err)
			} else {
				s.grow_blk = s.grow_blk + 1
			}
			//s.clusterMustGrow(ctx)
		}
	}
	return true
}

func (s *FTTrainSimulator) Remaining_work() float64 {
	return s.work2do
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

func (s *FTTrainSimulator) CalcNodePrice(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	goingPrice := b.BestAsk
	if goingPrice <= 0 {
		goingPrice = b.BestBid
	}
	if goingPrice <= 0 {
		goingPrice = 1.0
	}
	if gs == "SHRINK" && s.NodePricingProtected(n) {
		return max(max(b.BestBid, b.BestAsk), 1.0) + 0.01
	}
	pricingScale := s.PricingReconfigScale()
	reconfCost := s.Cold_start_time(n) * pricingScale * goingPrice
	baseTput, newTput := s.Profiled_marginal_util_tput(n, gs)
	marginalTput := newTput - baseTput
	remainBudget := s.Remaining_budget()
	remainWork := max(s.Remaining_work(), 1e-6)
	marginalPrice := (marginalTput * remainBudget) / remainWork
	if marginalPrice < 0 {
		marginalPrice = 0
	}
	valueOfNode := marginalPrice
	retPrice := valueOfNode
	if gs == "GROW" {
		retPrice = valueOfNode - reconfCost - (s.Time_till_next_checkpoint(n) * pricingScale * goingPrice)
	}
	if gs == "SHRINK" {
		retPrice = valueOfNode + (s.Time_since_last_checkpoint(n) * pricingScale * goingPrice)
	}
	retPrice = max(0.01, retPrice)
	log.Printf("[train-app pricing] gs=%s node=%s locality=%s relTo=%s bestBid=%.3f bestAsk=%.3f going=%.3f marginal_tput=%.3f remain_budget=%.3f remain_work=%.3f price=%.3f",
		gs, n.NodeType, n.Locality, n.RelTo, b.BestBid, b.BestAsk, goingPrice, marginalTput, remainBudget, remainWork, retPrice)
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

func (s *FTTrainSimulator) Cold_start_time(_ EA.NodeSpec) float64 {
	return 0.05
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
	sort.Slice(scores, func(i, j int) bool { return scores[i].score > scores[j].score })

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

package fcfs

import (
	"encoding/json"
	"fmt"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
	"path"
	"sort"
	"strconv"
	"sync"
	"time"
)

// -----------------------------------------------------------------
//
//	SCHEDULER
//
// -----------------------------------------------------------------
var Sched *Scheduler

type NodeState struct {
	Busy    bool
	Owner   string
	Pending []*shr.Claim // FIFO
}

type Fill struct {
	AppID        string
	OrderID      string
	TradingAccID string
	Instrument   string
	NodeName     string
	Quantity     uint32
}

type Preempted struct {
	AppID    string
	NodeName string
}

// Pop from head (FCFS), return nil if empty
func PopFront(q *[]*shr.Claim) *shr.Claim {
	if q == nil || len(*q) == 0 {
		return nil
	}
	c := (*q)[0]
	*q = (*q)[1:]
	return c
}

// Peek at head
func PeekFront(q []*shr.Claim) *shr.Claim {
	if len(q) == 0 {
		return nil
	}
	return q[0]
}

type Scheduler struct {
	Cluster *shr.Cluster
	State   map[string]*NodeState

	QName             map[string][]*shr.Claim
	QType             map[string][]*shr.Claim
	QTypeSO           map[string][]*shr.Claim
	QTypeSOSU         map[string][]*shr.Claim
	QTypeSOSUSock     map[string][]*shr.Claim
	QTypeSOSUSockNUMA map[string][]*shr.Claim

	PriorityPatterns []string
	// VictimPatterns names the tenant classes a priority claim may preempt
	// (and that are billed the preemptible price). Empty = every non-priority
	// tenant.
	VictimPatterns        []string
	PreemptionEnabled     bool
	NonPreemptPriceFactor float64
	// TierMode: each tenant chooses on-demand or spot itself (tiers.go); the
	// patterns above are then not used.
	TierMode bool
	Tiers    map[string]string

	// Mu guards the queues and node states: the job loop mutates them while
	// order-book requests read them from HTTP goroutines.
	Mu sync.RWMutex

	nextSeq uint64
}

func (s *Scheduler) PrintUtilization() {
	utilPrint := struct {
		TS   int64              `json:"ts"`
		Util map[string]float64 `json:"util"`
		Bmap string             `json:"bmap"`
	}{
		TS:   time.Now().Unix(),
		Util: make(map[string]float64),
	}

	for nodeType, nodeList := range s.Cluster.ByType {
		typeCnt := float64(0.0)
		for _, node := range nodeList {
			if s.State[node.Name].Busy {
				typeCnt = typeCnt + 1.0
			}
		}
		utilPrint.Util[nodeType] = typeCnt / float64(len(nodeList))
	}

	bits := make([]byte, 0, len(s.Cluster.Nodes))
	for _, node := range s.Cluster.Nodes {
		if s.State[node.Name].Busy {
			bits = append(bits, '1')
		} else {
			bits = append(bits, '0')
		}
	}
	utilPrint.Bmap = string(bits)
	out, err := json.Marshal(utilPrint)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(out))
}

func NewScheduler(nodes []*shr.Node) *Scheduler {
	c := &shr.Cluster{
		Nodes:              nodes,
		ByName:             make(map[string]*shr.Node),
		ByType:             make(map[string][]*shr.Node),
		ByTypeSO:           make(map[string][]*shr.Node), // type|so=#
		ByTypeSOSU:         make(map[string][]*shr.Node), // type|so=#|su=#
		ByTypeSOSUSock:     make(map[string][]*shr.Node), // type|so=#|su=#|sock=#
		ByTypeSOSUSockNUMA: make(map[string][]*shr.Node), // type|so=#|su=#|sock=#|numa=#
	}

	s := &Scheduler{
		Cluster:               c,
		State:                 make(map[string]*NodeState),
		QName:                 make(map[string][]*shr.Claim),
		QType:                 make(map[string][]*shr.Claim),
		QTypeSO:               make(map[string][]*shr.Claim),
		QTypeSOSU:             make(map[string][]*shr.Claim),
		QTypeSOSUSock:         make(map[string][]*shr.Claim),
		QTypeSOSUSockNUMA:     make(map[string][]*shr.Claim),
		Tiers:                 make(map[string]string),
		PreemptionEnabled:     false,
		NonPreemptPriceFactor: 1.0,
	}

	for _, n := range nodes {
		c.ByName[n.Name] = n
		c.ByType[n.Type] = append(c.ByType[n.Type], n)

		SOKey := shr.MakeSOKey(n)
		SOSUKey := shr.MakeSOSUKey(n)
		SOSUSockKey := shr.MakeSOSUSockKey(n)
		SOSUSockNUMAKey := shr.MakeSOSUSockNUMAKey(n)

		c.ByTypeSO[SOKey] = append(c.ByTypeSO[SOKey], n)
		c.ByTypeSOSU[SOSUKey] = append(c.ByTypeSOSU[SOSUKey], n)
		c.ByTypeSOSUSock[SOSUSockKey] = append(c.ByTypeSOSUSock[SOSUSockKey], n)
		c.ByTypeSOSUSockNUMA[SOSUSockNUMAKey] = append(c.ByTypeSOSUSockNUMA[SOSUSockNUMAKey], n)

		s.State[n.Name] = &NodeState{}
		if _, ok := s.QName[n.Name]; !ok {
			s.QName[n.Name] = make([]*shr.Claim, 0)
		}
		if _, ok := s.QType[n.Type]; !ok {
			s.QType[n.Type] = make([]*shr.Claim, 0)
		}
		if _, ok := s.QTypeSO[SOKey]; !ok {
			s.QTypeSO[SOKey] = make([]*shr.Claim, 0)
		}
		if _, ok := s.QTypeSOSU[SOSUKey]; !ok {
			s.QTypeSOSU[SOSUKey] = make([]*shr.Claim, 0)
		}
		if _, ok := s.QTypeSOSUSock[SOSUSockKey]; !ok {
			s.QTypeSOSUSock[SOSUSockKey] = make([]*shr.Claim, 0)
		}
		if _, ok := s.QTypeSOSUSockNUMA[SOSUSockNUMAKey]; !ok {
			s.QTypeSOSUSockNUMA[SOSUSockNUMAKey] = make([]*shr.Claim, 0)
		}
	}

	return s
}

// PriceForCaller is the posted per-tick price the caller is billed for a node
// whose list price is truePrice: list for everyone under FCFS; under FCFS-P
// (spot) list for the priority tenant and for tenants that cannot be
// preempted, and the discounted spot price for preemptible tenants.
func (s *Scheduler) PriceForCaller(callerAppID string, truePrice float64) float64 {
	if !s.PreemptionEnabled {
		return truePrice
	}
	if s.IsPreemptible(callerAppID) {
		return truePrice * s.NonPreemptPriceFactor
	}
	return truePrice
}

// Admits reports whether a BUY limit clears the posted price the caller would
// be billed. A preemptible tenant is admitted at the spot price it pays, not at
// list. A limit below the posted price is not an on-demand (or spot) request
// the contract can serve: it is refused and the tenant is told.
func (s *Scheduler) Admits(callerAppID string, listPrice, limit float64) bool {
	posted := s.PriceForCaller(callerAppID, listPrice)
	return limit >= posted-1e-9
}

func matchAny(patterns []string, appID string) bool {
	for _, pat := range patterns {
		ok, err := path.Match(pat, appID)
		if err != nil {
			continue
		}
		if ok {
			return true
		}
	}
	return false
}

func (s *Scheduler) IsPriority(appID string) bool {
	if !s.PreemptionEnabled {
		return false
	}
	if s.TierMode {
		return s.tierOf(appID) == TierOnDemand
	}
	return matchAny(s.PriorityPatterns, appID)
}

// IsPreemptible reports whether a holder may be reclaimed by a priority claim
// (and is billed the preemptible price).
func (s *Scheduler) IsPreemptible(appID string) bool {
	if !s.PreemptionEnabled || s.IsPriority(appID) {
		return false
	}
	if s.TierMode {
		return s.tierOf(appID) == TierSpot
	}
	if len(s.VictimPatterns) == 0 {
		return true
	}
	return matchAny(s.VictimPatterns, appID)
}

// BookDepth is the order-book answer: price level -> volume on each side,
// plus the posted per-tick price ("rent") the caller pays for what it holds
// or buys here. Only real orders appear: the ask side is the operator's offer
// of a FREE node at the caller's posted price, the bid side the limits of the
// claims actually waiting in the queue(s) that could take this node.
type BookDepth struct {
	Ask  map[string]string `json:"ask"`
	Bid  map[string]string `json:"bid"`
	Rent string            `json:"rent,omitempty"`
}

func priceLevel(p float64) string { return strconv.FormatFloat(p, 'f', 6, 64) }

func addLevel(m map[string]string, p float64) {
	k := priceLevel(p)
	v, _ := strconv.Atoi(m[k])
	m[k] = strconv.Itoa(v + 1)
}

// SetDepth is the book of a set of nodes (one type, one locality scope) whose
// waiting claims are queue. Caller must hold Mu (read).
func (s *Scheduler) SetDepth(callerAppID string, nodes []*shr.Node, queue []*shr.Claim) BookDepth {
	d := BookDepth{Ask: map[string]string{}, Bid: map[string]string{}}
	if len(nodes) == 0 {
		return d
	}
	posted := s.PriceForCaller(callerAppID, nodes[0].Price)
	d.Rent = priceLevel(posted)
	for _, n := range nodes {
		if st := s.State[n.Name]; st != nil && !st.Busy {
			addLevel(d.Ask, posted)
		}
	}
	for _, c := range queue {
		if c.Remaining > 0 {
			addLevel(d.Bid, c.Price)
		}
	}
	return d
}

// NodeDepth is the book of one exact node: an ask if it is free, the bids of
// every claim waiting in a queue this node can serve (type-wide and each
// locality scope that contains it), and the caller's posted price as rent.
// Caller must hold Mu (read).
func (s *Scheduler) NodeDepth(callerAppID, nodeName string) (BookDepth, bool) {
	n, ok := s.Cluster.ByName[nodeName]
	if !ok {
		return BookDepth{}, false
	}
	d := BookDepth{Ask: map[string]string{}, Bid: map[string]string{}}
	posted := s.PriceForCaller(callerAppID, n.Price)
	d.Rent = priceLevel(posted)
	if st := s.State[n.Name]; st != nil && !st.Busy {
		addLevel(d.Ask, posted)
	}
	queues := [][]*shr.Claim{
		s.QType[n.Type],
		s.QTypeSO[shr.MakeSOKey(n)],
		s.QTypeSOSU[shr.MakeSOSUKey(n)],
		s.QTypeSOSUSock[shr.MakeSOSUSockKey(n)],
		s.QTypeSOSUSockNUMA[shr.MakeSOSUSockNUMAKey(n)],
	}
	for _, q := range queues {
		for _, c := range q {
			if c.Remaining > 0 {
				addLevel(d.Bid, c.Price)
			}
		}
	}
	return d, true
}

// RemoveClaim drops claim c from ob_map[key] (a withdrawn or refused request).
// Caller must hold Mu.
func RemoveClaim(obMap map[string][]*shr.Claim, key string, c *shr.Claim) bool {
	q := obMap[key]
	for i, elem := range q {
		if elem == c {
			obMap[key] = append(q[:i:i], q[i+1:]...)
			return true
		}
	}
	return false
}

// sortedLevels is a helper for tests and logs.
func sortedLevels(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"x"+v)
	}
	sort.Strings(out)
	return out
}

// ANYWHERE ⇒ all nodes of that type; etc.
func (s *Scheduler) clusterNodesForClaim(req *shr.Claim) ([]*shr.Node, error) {
	var relN *shr.Node
	var ok bool

	// For locality-constrained requests, resolve the reference node
	if req.Locality != shr.ANYWHERE && req.Locality != "" {
		relN, ok = s.Cluster.ByName[req.RelTo]
		if !ok {
			return nil, fmt.Errorf("could not find RelTo node %q", req.RelTo)
		}
	}

	switch req.Locality {
	case shr.ANYWHERE:
		// All nodes of this type, anywhere
		nodes := s.Cluster.ByType[req.Type]
		return nodes, nil

	case shr.SCALE_OUT:
		SOKey := shr.MakeSOKey(relN)
		nodes := s.Cluster.ByTypeSO[SOKey]
		if len(nodes) == 0 {
			return nil, nil
		}
		return nodes, nil

	case shr.SCALE_UP:
		SOSUKey := shr.MakeSOSUKey(relN)
		nodes := s.Cluster.ByTypeSOSU[SOSUKey]
		if len(nodes) == 0 {
			return nil, nil
		}
		return nodes, nil

	case shr.SAME_SOCKET:
		SOSUSockKey := shr.MakeSOSUSockKey(relN)
		nodes := s.Cluster.ByTypeSOSUSock[SOSUSockKey]
		if len(nodes) == 0 {
			return nil, nil
		}
		return nodes, nil

	case shr.SAME_NUMA:
		SOSUSockNUMAKey := shr.MakeSOSUSockNUMAKey(relN)
		nodes := s.Cluster.ByTypeSOSUSockNUMA[SOSUSockNUMAKey]
		if len(nodes) == 0 {
			return nil, nil
		}
		return nodes, nil

	case "":
		// No locality: the node named RelTo.
		n, ok := s.Cluster.ByName[req.RelTo]
		if !ok {
			return nil, fmt.Errorf("could not find node %q", req.RelTo)
		}
		return []*shr.Node{n}, nil

	default:
		return nil, fmt.Errorf("unknown locality: %q", req.Locality)
	}
}

func (s *Scheduler) tryPreempt(c *shr.Claim, nodes []*shr.Node) ([]Fill, []Preempted, error) {
	var fills []Fill
	var err error
	var preemptions []Preempted

	for _, n := range nodes {
		if c.Remaining == 0 {
			break
		}

		st := s.State[n.Name]
		if !st.Busy {
			err = fmt.Errorf("found free node while trying to preempt: %s", n.Name)
			return fills, preemptions, err
		}
		// Only the classes the contract names may be reclaimed (paper: inference
		// preempts training); everyone else keeps what it holds.
		if !s.IsPreemptible(st.Owner) {
			continue
		}

		preemptions = append(preemptions, Preempted{AppID: st.Owner, NodeName: n.Name})

		// TODO: optionally update victim’s internal state (order mapping etc.)
		// For now: they just lose one node.

		// Give this node to the priority claim
		st.Owner = c.AppID
		c.Remaining--

		fills = append(fills, Fill{
			OrderID:      c.ReqID,
			TradingAccID: c.TAID,
			Instrument:   c.Type,
			NodeName:     n.Name,
			Quantity:     1,
		})
	}

	return fills, preemptions, err
}

func (s *Scheduler) NewClaim(c *shr.Claim, ob_key string, ob_map map[string][]*shr.Claim) ([]Fill, []Preempted, error) {
	// Global sequence for FCFS across overlapping queues
	s.nextSeq++
	c.Seq = s.nextSeq

	var trades []Fill

	if c.Amount == 0 {
		c.Amount = 1
	}
	c.Remaining = c.Amount

	// 1) Find matching nodes for this claim (type + locality)
	var err error
	nodes, err := s.clusterNodesForClaim(c)
	if err != nil {
		return trades, nil, err
	}

	// 2) Try to allocate immediately
	for _, n := range nodes {
		if c.Remaining == 0 {
			break
		}
		st := s.State[n.Name]
		if !st.Busy {
			st.Busy = true
			st.Owner = c.AppID
			c.Remaining--

			trades = append(trades, Fill{
				OrderID:      c.ReqID,
				TradingAccID: c.TAID,
				Instrument:   c.Type,
				NodeName:     n.Name,
				Quantity:     1,
			})
		}
	}

	// Try Preemption
	var preemptions []Preempted
	var preemptors []Fill
	if c.Remaining > 0 && s.IsPriority(c.AppID) {
		preemptors, preemptions, err = s.tryPreempt(c, nodes)
		if err != nil {
			return trades, preemptions, err
		}
		trades = append(trades, preemptors...)
	}

	// 3) All matching nodes busy => enqueue into this order book
	if c.Remaining > 0 {
		if ob_map == nil {
			return trades, preemptions, fmt.Errorf("nil OrderQueue for order %s", c.ReqID)
		}
		// non-priority: regular FIFO at tail
		if !s.IsPriority(c.AppID) {
			ob_map[ob_key] = append(ob_map[ob_key], c)
			return trades, preemptions, nil
		}

		// priority: insert before first non-priority claim
		sSlice := ob_map[ob_key]
		idx := len(sSlice)
		for i, existing := range sSlice {
			if !s.IsPriority(existing.AppID) {
				idx = i
				break
			}
		}

		if idx == len(sSlice) {
			// all existing are priority (or empty): append at end
			ob_map[ob_key] = append(sSlice, c)
			return trades, preemptions, nil
		}

		// insert at idx, keeping order among existing priority claims
		sSlice = append(sSlice, nil)       // grow by 1
		copy(sSlice[idx+1:], sSlice[idx:]) // shift right
		sSlice[idx] = c
		ob_map[ob_key] = sSlice
	}

	return trades, preemptions, nil
}

func (s *Scheduler) Relinquish(nodeName, owner_AppId string) ([]Fill, error) {
	var res []Fill
	ns := s.State[nodeName]
	if ns.Owner != owner_AppId {
		return res, fmt.Errorf("Relinquish requested by %s who is != %s, owner of %s",
			owner_AppId, ns.Owner, nodeName)
	}

	n := s.Cluster.ByName[nodeName]
	if n == nil {
		ns.Busy = false
		ns.Owner = ""
		return res, fmt.Errorf("unknown node %s", nodeName)
	}

	// gather candidate queues this node can satisfy
	type head struct {
		c     *shr.Claim
		qType shr.LocalityType
		key   string
	}

	candidates := make([]head, 0, 5)

	// ANYWHERE
	if q := s.QType[n.Type]; len(q) > 0 {
		candidates = append(candidates, head{
			c:     q[0],
			qType: shr.ANYWHERE,
			key:   n.Type, // the key used when enqueuing
		})
	}

	// locality scopes
	SOKey := shr.MakeSOKey(n)
	SOSUKey := shr.MakeSOSUKey(n)
	SOSUSockKey := shr.MakeSOSUSockKey(n)
	SOSUSockNUMAKey := shr.MakeSOSUSockNUMAKey(n)

	if q := s.QTypeSO[SOKey]; len(q) > 0 {
		candidates = append(candidates, head{
			c:     q[0],
			qType: shr.SCALE_OUT,
			key:   SOKey,
		})
	}
	if q := s.QTypeSOSU[SOSUKey]; len(q) > 0 {
		candidates = append(candidates, head{
			c:     q[0],
			qType: shr.SCALE_UP,
			key:   SOSUKey,
		})
	}
	if q := s.QTypeSOSUSock[SOSUSockKey]; len(q) > 0 {
		candidates = append(candidates, head{
			c:     q[0],
			qType: shr.SAME_SOCKET,
			key:   SOSUSockKey,
		})
	}
	if q := s.QTypeSOSUSockNUMA[SOSUSockNUMAKey]; len(q) > 0 {
		candidates = append(candidates, head{
			c:     q[0],
			qType: shr.SAME_NUMA,
			key:   SOSUSockNUMAKey,
		})
	}

	if len(candidates) == 0 {
		ns.Busy = false
		ns.Owner = ""
		return res, nil
	}

	// pick winner: priority beats non-priority, FCFS within class
	best := candidates[0]
	for _, cand := range candidates[1:] {
		candPri := s.IsPriority(cand.c.AppID)
		bestPri := s.IsPriority(best.c.AppID)

		switch {
		case bestPri && !candPri:
			// current best is priority, cand is non-priority -> keep best
			continue

		case !bestPri && candPri:
			// cand is priority, best is non-priority -> cand wins regardless of Seq
			best = cand

		default:
			// same class (both priority or both non-priority) -> FCFS by Seq
			if cand.c.Seq < best.c.Seq {
				best = cand
			}
		}
	}

	var q []*shr.Claim
	switch best.qType {
	case shr.ANYWHERE:
		q = s.QType[best.key]
	case shr.SCALE_OUT:
		q = s.QTypeSO[best.key]
	case shr.SCALE_UP:
		q = s.QTypeSOSU[best.key]
	case shr.SAME_SOCKET:
		q = s.QTypeSOSUSock[best.key]
	case shr.SAME_NUMA:
		q = s.QTypeSOSUSockNUMA[best.key]
	}

	// NOTE: we *peek*, not pop
	winner := PeekFront(q)
	if winner == nil {
		ns.Busy = false
		ns.Owner = ""
		return res, nil
	}

	// consume one unit of this claim, but keep it at head
	winner.Remaining--

	ns.Busy = true
	ns.Owner = winner.AppID

	res = append(res, Fill{
		OrderID:      winner.ReqID,
		TradingAccID: winner.TAID,
		Instrument:   winner.Type,
		NodeName:     nodeName,
		Quantity:     1,
	})

	// only when fully satisfied do we pop it
	if winner.Remaining == 0 {
		_ = PopFront(&q)
		switch best.qType {
		case shr.ANYWHERE:
			s.QType[best.key] = q
		case shr.SCALE_OUT:
			s.QTypeSO[best.key] = q
		case shr.SCALE_UP:
			s.QTypeSOSU[best.key] = q
		case shr.SAME_SOCKET:
			s.QTypeSOSUSock[best.key] = q
		case shr.SAME_NUMA:
			s.QTypeSOSUSockNUMA[best.key] = q
		}
	}

	return res, nil
}

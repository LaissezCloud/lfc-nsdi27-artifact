package fsms

import (
	"context"
	"math"
	"sort"
	"sync"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// Tenants with deadlines (batch, train), from the paper (Evaluation: tenants "have deadlines and bid by
// urgency"; deadlines are satisfiable in isolation; a batch tenant ahead of
// schedule trades down or pauses; Design: urgency from remaining work and
// remaining time).
//
// Rule 1, implemented here: meeting the deadline comes first. Among the
// options that still finish in time -- restart included, and payable from the
// remaining budget -- the tenant takes the cheapest (total rent to finish).
// If none finishes, it takes the one that gets the most work done within its
// budget by the deadline. "Stay" (change nothing) is always an option, so a
// tenant on track does not grow and a tenant that cannot gain does not move.
// The same rule runs in every arm; under a posted price the prices are the
// posted ones and a node can be had only while one is free.

// planOption is one configuration the tenant could move to.
type planOption struct {
	spec      EA.NodeSpec // the node to request (zero for stay)
	price     float64     // price per tick of the requested node as the book shows it (or the own bid)
	stay      bool
	rateCold  float64 // work per tick while the change integrates
	cold      float64 // ticks until the new configuration runs
	rate      float64 // work per tick afterwards
	spendRate float64 // rent per tick for everything held afterwards
	available bool    // the node can be had now (a free node, or a bid can take one)
	priced    bool    // the price is known
	free      bool    // the book shows a free node (an ask) right now
	posted    bool    // the market posts its price; it shows no demand by others
}

// finishTicks is the time the option needs for `work`.
func (o planOption) finishTicks(work float64) float64 {
	if work <= 0 {
		return 0
	}
	if o.rateCold > 0 && work <= o.rateCold*o.cold {
		return work / o.rateCold
	}
	if o.rate <= 0 {
		return math.Inf(1)
	}
	return o.cold + (work-o.rateCold*o.cold)/o.rate
}

// workWithin is the work the option does in `ticks`, paying its rent from
// `budget` (it stops when the budget is gone).
func (o planOption) workWithin(ticks, budget float64) float64 {
	t := ticks
	if o.spendRate > 0 {
		t = min(t, budget/o.spendRate)
	}
	if t <= 0 {
		return 0
	}
	if t <= o.cold {
		return o.rateCold * t
	}
	return o.rateCold*o.cold + o.rate*(t-o.cold)
}

// choosePlan applies rule 1 and returns the index of the chosen option.
// Options whose request recently went unfilled (avoid) are passed over while
// another option qualifies. Ties: known prices first, then stay, then input
// order.
//
// Waiting in line: when nothing that can be had now beats staying and staying
// does not finish (the tenant needs a node), an option that only lacks a free
// node (posted price, every node taken) is requested anyway, so the tenant
// queues for it -- the best of those by the same rule. Under FCFS the request
// keeps its place in line, and under FCFS-P a priority tenant's request is what
// lets the scheduler preempt. In LaissezCloud every option is available, so
// this changes nothing there.
func choosePlan(opts []planOption, work, ticksLeft, budget float64, avoid map[string]int) int {
	i := choosePlanNow(opts, work, ticksLeft, budget, avoid)
	if i >= 0 && !opts[i].stay {
		return i
	}
	queue := false
	q := make([]planOption, len(opts))
	for k, o := range opts {
		q[k] = o
		if o.stay && o.finishTicks(work) <= ticksLeft && o.spendRate*o.finishTicks(work) <= budget+1e-9 {
			return i // staying finishes: no need to wait for a node
		}
		if !o.stay && !o.available {
			q[k].available = true
			queue = true
		}
	}
	if !queue {
		return i
	}
	if j := choosePlanNow(q, work, ticksLeft, budget, avoid); j >= 0 && !q[j].stay && !opts[j].available {
		return j
	}
	return i
}

// choosePlanNow is rule 1 over the options that can be had now.
func choosePlanNow(opts []planOption, work, ticksLeft, budget float64, avoid map[string]int) int {
	finishCost := func(o planOption) (float64, bool) {
		if !o.stay && !o.available {
			return 0, false
		}
		f := o.finishTicks(work)
		if f > ticksLeft {
			return 0, false
		}
		cost := o.spendRate * f
		if cost > budget+1e-9 {
			return 0, false
		}
		return cost, true
	}
	skipped := func(o planOption, useAvoid bool) bool {
		if !useAvoid || o.stay {
			return false
		}
		_, bad := avoid[specKey(o.spec)]
		return bad
	}
	pick := func(useAvoid bool) int {
		best, bestCost := -1, 0.0
		for i, o := range opts {
			if skipped(o, useAvoid) {
				continue
			}
			cost, ok := finishCost(o)
			if !ok {
				continue
			}
			if best < 0 {
				best, bestCost = i, cost
				continue
			}
			b := opts[best]
			pk, bk := o.stay || o.priced, b.stay || b.priced
			switch {
			case pk != bk:
				if pk {
					best, bestCost = i, cost
				}
			case cost < bestCost-1e-9:
				best, bestCost = i, cost
			case math.Abs(cost-bestCost) <= 1e-9 && o.stay && !b.stay:
				best, bestCost = i, cost
			}
		}
		if best >= 0 {
			return best
		}
		// Most work within the budget, among options with a known price first
		// (an unknown price would count as free); unpriced ones only when no
		// priced option gets any work done.
		fallback := -1
		for _, wantPriced := range []bool{true, false} {
			best = -1
			bestWork := -1.0
			for i, o := range opts {
				if skipped(o, useAvoid) || (!o.stay && !o.available) || (o.stay || o.priced) != wantPriced {
					continue
				}
				w := o.workWithin(ticksLeft, budget)
				if w > bestWork+1e-9 || (math.Abs(w-bestWork) <= 1e-9 && o.stay && best >= 0 && !opts[best].stay) {
					best, bestWork = i, w
				}
			}
			if best >= 0 && bestWork > 1e-9 {
				return best
			}
			if fallback < 0 {
				fallback = best
			}
		}
		return fallback
	}
	if i := pick(true); i >= 0 {
		return i
	}
	return pick(false)
}

// optionPrice is what taking a node costs per tick, whether it can be had now
// and whether the price is known. Under a posted price (FCFS, FCFS-P) a node
// can be had only while one is free (an ask). In LaissezCloud a held node is
// taken by outbidding its holder, whose value nobody sees: when the book shows
// no price (every node of the type held, no ask, no bid by others) the tenant
// counts the node at its own bid -- what it would pay if it wins (ownBid) --
// and the option stays marked unpriced, so options with a known price rank
// first.
func optionPrice(b EA.OrderBook, ownBid float64) (price float64, available, priced bool) {
	if b.Posted > 0 {
		return b.Posted, b.BestAsk > 0, true
	}
	if p := acquirePrice(b); p > 0 {
		return p, true, true
	}
	return max(ownBid, 0), true, false
}

// heldRent is the rent per tick of the nodes a tenant holds, from their books.
func heldRent(ctx context.Context, api *EAClient, nodes []string) float64 {
	total := 0.0
	for _, n := range nodes {
		if b, err := readBook(ctx, api, n, "", ""); err == nil {
			total += holdPrice(b)
		}
	}
	return total
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Rule 2: urgency = time the remaining work needs / time left (paper, Design:
// urgency from remaining work and remaining time). The bid is the tenant's
// value of what the node contributes (budget per unit of remaining work times
// the node's useful rate) scaled by urgency: above 1 (behind) it rises, but
// not past what the budget allows per tick over the node's hold; below 1
// (ahead) it falls. On time (1) it is the value itself.

// urgencyOf is need / left; +Inf when no time is left.
func urgencyOf(need, left float64) float64 {
	if need <= 0 {
		return 0
	}
	if left <= 0 {
		return math.Inf(1)
	}
	return need / left
}

// timeNeeded is the time `work` needs at `rate`, or, holding nothing, after a
// cold start on the fastest single node (`best`).
func timeNeeded(work, rate, cold, best float64) float64 {
	if work <= 0 {
		return 0
	}
	if rate > 0 {
		return work / rate
	}
	if best <= 0 {
		return math.Inf(1)
	}
	return cold + work/best
}

// plannedPrices remembers, per machine type, the price at which rule 1
// decided to take a node it has requested. The bid for that request is at
// least this price, so the request does not rest below the ask rule 1 chose.
type plannedPrices struct {
	mu sync.Mutex
	m  map[string]float64
}

// reset forgets earlier plans (a new request round).
func (pp *plannedPrices) reset() {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	pp.m = map[string]float64{}
}

func (pp *plannedPrices) set(nodeType string, price float64) {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	if pp.m == nil {
		pp.m = map[string]float64{}
	}
	pp.m[machTypeOf(nodeType)] = price
}

// get is the planned price for nodeType's type, 0 if none.
func (pp *plannedPrices) get(nodeType string) float64 {
	pp.mu.Lock()
	defer pp.mu.Unlock()
	return pp.m[machTypeOf(nodeType)]
}

func (pp *plannedPrices) floor(nodeType string, bid float64) float64 {
	return max(bid, pp.get(nodeType))
}

// urgentPrice scales value by urgency u; above 1 it is capped by budgetCap
// (never below the value itself, which is budget-derived already).
func urgentPrice(value, u, budgetCap float64) float64 {
	if value <= 0 {
		return 0
	}
	if u <= 1 {
		return value * u
	}
	return min(value*u, max(value, budgetCap))
}

// budgetRate is what the remaining budget pays per tick for `hold` ticks on
// top of `committed` rent per tick.
func budgetRate(budget float64, hold int, committed float64) float64 {
	return max(0.0, budget/float64(max(hold, 1))-committed)
}

// Rule 3: a tenant far enough ahead may give up a node whose price exceeds
// its current value and pause. canPause: at its committed rate it still
// finishes by the deadline after two restarts.
func canPause(work, left, cold, rate float64) bool {
	if work <= 0 {
		return true
	}
	return rate > 0 && left >= work/rate+2*cold
}

// canReturn: a pause also needs the remaining budget to pay the current rent
// for the rest of the job after a restart, or enough time to wait
// (left >= 2*work/rate + 2*cold).
func canReturn(rent, budget, work, left, rate, cold float64) bool {
	if work <= 0 {
		return true
	}
	if rate <= 0 {
		return false
	}
	if growFastest() {
		return left >= 2*(work/rate)+2*cold
	}
	return budget >= rent*(work/rate+cold) || left >= 2*(work/rate)+2*cold
}

// markQueued marks the option a tenant has already requested as available:
// its request holds a place (an FCFS queue position, a resting bid), so a
// type with no free node is not a reason to withdraw it.
func markQueued(opts []planOption, key string) []planOption {
	for i := range opts {
		if !opts[i].stay && specKey(opts[i].spec) == key {
			opts[i].available = true
		}
	}
	return opts
}

// pauseMemo records, per machine type, the rent at which a tenant ahead of
// schedule gave a node up; while it stays ahead (urgency below 1) it does not
// take a node of that type at that price or above. Used from the EA's pricing
// goroutine and the FSM loop, hence the lock.
type pauseMemo struct {
	mu sync.Mutex
	at map[string]float64
}

func (p *pauseMemo) note(nodeType string, rent float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.at == nil {
		p.at = map[string]float64{}
	}
	p.at[machTypeOf(nodeType)] = rent
}

// blocks reports whether taking a node of nodeType at price is barred.
func (p *pauseMemo) blocks(nodeType string, price, urgency float64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	r, ok := p.at[machTypeOf(nodeType)]
	if !ok {
		return false
	}
	if urgency >= 1 || price < r-1e-9 {
		delete(p.at, machTypeOf(nodeType))
		return false
	}
	return true
}

// acceptedRents is, per held node, the rent the tenant's plan accepted for it:
// the price rule 1 planned with when it requested the node, or the rent of the
// node when the tenant first prices it as held, whichever is higher. A node
// the tenant still finds useful is kept while its rent is at or below that.
type acceptedRents struct {
	mu sync.Mutex
	at map[string]float64
}

// keep reports whether node, held at rent, is within what the plan accepted
// (planned is the price rule 1 planned with for its type, 0 if none).
func (a *acceptedRents) keep(node string, rent, planned float64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.at == nil {
		a.at = map[string]float64{}
	}
	acc, ok := a.at[node]
	if !ok {
		acc = max(planned, rent)
		a.at[node] = acc
	}
	return rent <= acc+1e-9
}

// forget drops a node the tenant no longer holds.
func (a *acceptedRents) forget(node string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.at, node)
}

// redirectWaiting decides what a tenant whose request has waited past its
// timeout does: if rule 1, applied to "stay" and the options of OTHER types
// that show a free node now, prefers one of them to staying, it returns that
// option's index (cancel the waiting request and take the free node);
// otherwise -1 (keep waiting). Only a free node qualifies.
func redirectWaiting(opts []planOption, waitingType string, work, left, budget float64) int {
	idx := []int{}
	sub := []planOption{}
	for i, o := range opts {
		if !o.stay && (!o.free || machTypeOf(o.spec.NodeType) == waitingType) {
			continue
		}
		idx = append(idx, i)
		sub = append(sub, o)
	}
	j := choosePlanNow(sub, work, left, budget, nil)
	if j < 0 || sub[j].stay || sub[j].workWithin(left, budget) <= 0 {
		return -1
	}
	return idx[j]
}

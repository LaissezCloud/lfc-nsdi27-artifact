package fsms

import "log"

// spendLedger is a tenant's hard budget limit, the same for every tenant type
// and every market arm. A tenant pays each tick's charge (the rent of what it
// holds, from the EA's billing) until the tick in which its budget runs out;
// that tick is paid in full, so spend never exceeds the budget by more than
// one tick's charge. From then on the tenant can pay nothing: it is charged
// nothing, it stops (its FSM moves to a terminal state in the same tick, so no
// later work is credited) and it releases what it holds.
type spendLedger struct {
	spent         float64
	exhausted     bool
	exhaustedTick int
	// unpaidNodeTicks counts node-ticks held after the tick in which the budget
	// ran out (the release drain), which nobody pays for. Reported in the stats
	// so the free drain is visible (it applies to every arm alike).
	unpaidNodeTicks int
}

// noteDrain records the nodes still held in a tick after the budget ran out.
func (l *spendLedger) noteDrain(tick, nodes int) {
	if l.exhausted && tick > l.exhaustedTick && nodes > 0 {
		l.unpaidNodeTicks += nodes
	}
}

// budgetDetails are the stats fields every tenant reports about its limit.
func (l *spendLedger) budgetDetails(d map[string]any) map[string]any {
	d["bankrupt"] = l.exhausted
	if l.exhausted {
		d["budget_exhausted_tick"] = l.exhaustedTick
	}
	d["unpaid_node_ticks"] = l.unpaidNodeTicks
	return d
}

// heldStats is a stats line held back until a bankrupt tenant's nodes have
// drained, so it can carry the final unpaid_node_ticks. Tenants that did not
// run out print it at once.
type heldStats struct {
	set     bool
	st, et  int64
	wd      float64
	pass    bool
	rate    float64
	details map[string]any
}

func (h *heldStats) hold(st, et int64, wd float64, pass bool, rate float64, details map[string]any) {
	*h = heldStats{set: true, st: st, et: et, wd: wd, pass: pass, rate: rate, details: details}
}

func (h *heldStats) flush(l *spendLedger) {
	if !h.set {
		return
	}
	PrintJobStatsWithDetails(h.st, h.et, h.wd, h.pass, h.rate, l.budgetDetails(h.details))
	h.set = false
}

// charge books one tick's charge against limit and returns what was paid.
func (l *spendLedger) charge(amount, limit float64, tick int, who string) float64 {
	if l.exhausted || amount <= 0 {
		return 0
	}
	l.spent += amount
	if l.spent >= limit {
		l.exhausted = true
		l.exhaustedTick = tick
		log.Printf("[%s] budget exhausted at tick %d: spent %.3f of %.3f (last tick %.3f); stopping and releasing nodes",
			who, tick, l.spent, limit, amount)
	}
	return amount
}

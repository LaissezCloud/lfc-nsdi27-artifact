package fsms

import "strings"

// Budget-driven rate bidding, shared by the batch, train and infer FSMs
//
// The market charges a holder the best outstanding bid on each held node
// EVERY TICK (ea.BillingSnapshot), so a bid is a per-tick RATE, not a total.
// A tenant derives the value of hardware from the budget it was given to
// accomplish its task -- budget and miss penalty are one concept:
//
//	value per unit of work   v = p + m * B_rem / W_rem     (defaults p = 0, m = 1)
//	bid / ask for node n       = v * useful_rate(n)
//
// useful_rate is the work per tick the node contributes toward closing the
// tenant's SLO gap (GROW), or the shortfall per tick its loss would open
// (SHRINK), net of the work the reconfiguration wastes (cold-start stalls),
// per tick of the time the node is actually held. A node that closes no gap
// is worth the floor (do not buy it); a held node that opens no gap is asked
// at the floor (release it). The tenant thus consumes the least it can while
// still meeting its goal, and pays at most what its budget makes the work
// worth. Each FSM defines useful_rate from its own runtime model; see
// Useful_rate in batchslo_fsm.go, fttrain_fsm.go and llminfer_fsm.go.

// bidFloor is the smallest price the matching engine treats as a limit order
// (zero is a market order).
const bidFloor = 0.01

// budgetValuePerWork is v above. Budget below zero is worth nothing; remaining
// work is floored at one unit so the last unit is valued at the whole
// remaining budget (the budget exists only to finish the task).
func budgetValuePerWork(basePenalty, missPenaltyCoeff, remainingBudget, remainingWork float64) float64 {
	return basePenalty + missPenaltyCoeff*max(remainingBudget, 0.0)/max(remainingWork, 1.0)
}

// machTypeOf strips the instance suffix from an exact node name
// ("H100_0001" -> "H100"); type-level names pass through unchanged.
func machTypeOf(nodeType string) string {
	return strings.SplitN(nodeType, "_", 2)[0]
}

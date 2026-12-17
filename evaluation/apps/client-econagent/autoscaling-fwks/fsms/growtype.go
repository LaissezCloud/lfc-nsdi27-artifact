package fsms

import (
	"context"
	"math"
	"sort"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// Choosing among compatible node types (and, for training, scopes) by cost per
// unit of progress. Paper (Evaluation, "Workloads"): "Batch tenants run on any
// compatible node"; "tenants request any hardware they can use" ("Baselines").
// The tenant compares, for each candidate it could request, the price it would
// pay per tick against the useful work per tick the candidate adds. Useful work
// is the tenant's own Useful_rate, which is already net of the reconfiguration
// the candidate causes (cold start, stalls), so the ratio is the cost per unit
// of progress INCLUDING the reconfiguration cost.
//
// These helpers decide WHICH node to ask for. What the tenant offers for it
// (the bid, or whether it accepts a posted price) stays with the tenant's
// pricing function, so the same choice runs under lfc, fcfs and fcfs-preempt.

// growCandidate is one node the tenant could request, with the book at the
// scope it would be requested at.
type growCandidate struct {
	spec   EA.NodeSpec
	book   EA.OrderBook
	useful float64 // useful work per tick, net of reconfiguration
}

// acquirePrice is what one more node at this scope costs per tick as far as
// the book shows: the ask of a free node; with none free, the rent (FCFS: the
// posted price the tenant would be billed; LaissezCloud: Rent equals the best
// bid by others, the bid the tenant must beat). 0 means the book shows no price.
func acquirePrice(b EA.OrderBook) float64 {
	if b.BestAsk > 0 {
		return b.BestAsk
	}
	if b.Rent > 0 {
		return b.Rent
	}
	return max(b.BestBid, 0.0)
}

// holdPrice is what holding an exact node costs per tick: the rent (the
// posted price, or the best bid by others). 0 means unknown.
func holdPrice(b EA.OrderBook) float64 {
	if b.Rent > 0 {
		return b.Rent
	}
	return max(b.BestBid, 0.0)
}

// costPerProgress is price per unit of useful work; +Inf when the candidate
// adds nothing, and NaN when the book shows no price.
func costPerProgress(price, useful float64) float64 {
	if useful <= 0 {
		return math.Inf(1)
	}
	if price <= 0 {
		return math.NaN()
	}
	return price / useful
}


// specKey identifies a request (type and scope).
func specKey(n EA.NodeSpec) string { return n.NodeType + "|" + n.Locality + "|" + n.RelTo }

// growAvoidTicks is how long a request that went unfilled or was refused is
// passed over in favour of other candidates.
const growAvoidTicks = 2 * pendingGrowTimeoutTicks

// pruneAvoid drops entries whose avoid window has ended.
func pruneAvoid(avoid map[string]int, tick int) {
	for k, until := range avoid {
		if tick >= until {
			delete(avoid, k)
		}
	}
}


// sortedTypes returns the keys of a per-type rate table in name order, so the
// candidate order (and with it every tie) is deterministic.
func sortedTypes(rates map[string]float64) []string {
	types := make([]string, 0, len(rates))
	for t, r := range rates {
		if r > 0 {
			types = append(types, t)
		}
	}
	sort.Strings(types)
	return types
}

// readBook is the tenant's one entry point for a price query at a scope
// (type book with locality, or an exact node with empty locality). Types not
// in this cluster return an error and are skipped by callers.
//
// The market answers with price-level depth; EA.ParseBook turns it into best
// bid, best ask and rent.
var readBook = func(ctx context.Context, api *EAClient, nodeType, locality, relTo string) (EA.OrderBook, error) {
	var book EA.OrderBook
	body, err := api.GetBooks(ctx, nodeType, locality, relTo)
	if err != nil {
		return book, err
	}
	return EA.ParseBook(body)
}

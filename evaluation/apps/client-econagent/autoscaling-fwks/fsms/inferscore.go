package fsms

import (
	"time"

	TG "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/tracegen"
)

// inferScore is infer's score as the paper defines it (Evaluation, Metrics: "the
// fraction of responses meeting the latency objective"). It only observes: it
// keeps its own first-in first-out queue of the trace's requests beside
// work2do and changes nothing infer does.
//
// A request that arrives in tick t is served from tick t+1 with that tick's
// capacity, as work2do is; it is on time if fully served within target ticks
// of its arrival (by tick t+target); an older request is dropped and missed.
// Counted are the requests that arrive in ticks 0..horizon-target, i.e. every
// request whose target ticks end within the planned run, also those after an
// early stop (missed). Requests are counted, not work; ticks without requests
// count neither way; no request at all scores 0.
type inferScore struct {
	target  int // latency objective in ticks
	horizon int // last tick of the planned run
	queue   []inferRequest
	total   int // requests counted
	onTime  int // of these, fully served within target ticks
	done    bool
}

type inferRequest struct {
	tick int     // arrival tick
	rem  float64 // work not yet served
}

const inferScoreEps = 1e-9

func newInferScore(target, horizon int) *inferScore {
	return &inferScore{target: target, horizon: horizon}
}

// lastCounted is the last arrival tick that is counted.
func (q *inferScore) lastCounted() int { return q.horizon - q.target }

// serve spends one tick's capacity on the queue, oldest request first, after
// dropping the requests whose target has passed.
func (q *inferScore) serve(tick int, capacity float64) {
	if q.done {
		return
	}
	for len(q.queue) > 0 && tick-q.queue[0].tick > q.target {
		q.queue = q.queue[1:] // missed
	}
	for len(q.queue) > 0 && q.queue[0].tick < tick {
		head := &q.queue[0]
		if head.rem > capacity+inferScoreEps {
			head.rem -= capacity
			return
		}
		capacity -= head.rem
		q.queue = q.queue[1:]
		q.onTime++
	}
}

// arrive adds the requests of one tick (their work each).
func (q *inferScore) arrive(tick int, work []float64) {
	if q.done || tick > q.lastCounted() {
		return
	}
	for _, w := range work {
		q.queue = append(q.queue, inferRequest{tick: tick, rem: w})
		q.total++
	}
}

// finish ends the run: requests still queued are missed, and so are the
// future counted requests that a run stopped early never saw.
func (q *inferScore) finish(future int) {
	if q.done {
		return
	}
	q.queue = nil
	q.total += max(future, 0)
	q.done = true
}

func (q *inferScore) rate() float64 {
	if q.total <= 0 {
		return 0
	}
	return float64(q.onTime) / float64(q.total)
}

// allOnTime is slo_pass: at least one request and every one on time.
func (q *inferScore) allOnTime() bool { return q.total > 0 && q.onTime == q.total }

// countTraceRequests counts the requests infer's trace cursor would read in
// ticks first..last (inclusive), starting at cursor base: the same steps as the
// tick loop (a fixed window per tick; an empty window restarts at start).
func countTraceRequests(tbl *TG.Table, base, start time.Time, step time.Duration, first, last int) int {
	n := 0
	for t := first; t <= last; t++ {
		next := base.Add(step)
		reqs := tbl.Between(base, next)
		base = next
		if len(reqs) == 0 {
			base = start
		}
		n += len(reqs)
	}
	return n
}

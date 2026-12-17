package fsms

import (
	"strings"
	"testing"
	"time"

	TG "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/tracegen"
)

// runScore drives an inferScore as the tick loop does: in each tick first the
// service with that tick's capacity (from tick 1 on), then the tick's arrivals.
func runScore(target, horizon, ticks int, capacity func(int) float64, arrivals map[int][]float64) *inferScore {
	q := newInferScore(target, horizon)
	for t := 0; t < ticks; t++ {
		if t > 0 {
			q.serve(t, capacity(t))
		}
		q.arrive(t, arrivals[t])
	}
	return q
}

func constCap(c float64) func(int) float64 { return func(int) float64 { return c } }

func wantScore(t *testing.T, name string, q *inferScore, total, onTime int) {
	t.Helper()
	if q.total != total || q.onTime != onTime {
		t.Fatalf("%s: %d of %d on time, want %d of %d", name, q.onTime, q.total, onTime, total)
	}
	want := 0.0
	if total > 0 {
		want = float64(onTime) / float64(total)
	}
	near(t, name, q.rate(), want)
	if q.allOnTime() != (total > 0 && onTime == total) {
		t.Fatalf("%s: allOnTime %v", name, q.allOnTime())
	}
}

func TestInferScoreEnoughCapacity(t *testing.T) {
	q := runScore(30, 750, 751, constCap(10), map[int][]float64{0: {1, 2}, 100: {3}, 720: {4}})
	q.finish(0)
	wantScore(t, "enough capacity", q, 4, 4)
}

func TestInferScoreNoCapacity(t *testing.T) {
	q := runScore(30, 750, 751, constCap(0), map[int][]float64{0: {1, 2}, 400: {1}})
	q.finish(0)
	wantScore(t, "no capacity", q, 3, 0)
}

// Two requests of work 1 per tick, capacity 1, target 1: each tick serves one;
// the other is dropped in the next tick. Horizon 5: arrivals in ticks 0..4.
func TestInferScoreHalf(t *testing.T) {
	arr := map[int][]float64{}
	for t := 0; t <= 5; t++ {
		arr[t] = []float64{1, 1}
	}
	q := runScore(1, 5, 6, constCap(1), arr)
	q.finish(0)
	wantScore(t, "half", q, 10, 5)
}

// A burst of 6 (or 8) requests of work 1 in tick 0, capacity 2, target 3:
// ticks 1-3 serve 6; with 8 the last 2 are dropped in tick 4.
func TestInferScoreBurst(t *testing.T) {
	q := runScore(3, 10, 11, constCap(2), map[int][]float64{0: {1, 1, 1, 1, 1, 1}})
	q.finish(0)
	wantScore(t, "burst of 6", q, 6, 6)
	q = runScore(3, 10, 11, constCap(2), map[int][]float64{0: {1, 1, 1, 1, 1, 1, 1, 1}})
	q.finish(0)
	wantScore(t, "burst of 8", q, 8, 6)
}

// Work 3, target 2: capacity 1 serves 2 of it by tick 2 (missed); 1.5 serves
// it in tick 2. Work 2.5 then 0.5, capacity 1.5: 1.5 + (1.0 and 0.5) by tick 2.
func TestInferScorePartialService(t *testing.T) {
	q := runScore(2, 10, 11, constCap(1), map[int][]float64{0: {3}})
	q.finish(0)
	wantScore(t, "work 3 at capacity 1", q, 1, 0)
	q = runScore(2, 10, 11, constCap(1.5), map[int][]float64{0: {3}})
	q.finish(0)
	wantScore(t, "work 3 at capacity 1.5", q, 1, 1)
	q = runScore(2, 10, 3, constCap(1.5), map[int][]float64{0: {2.5, 0.5}})
	if q.onTime != 2 || len(q.queue) != 0 {
		t.Fatalf("two requests sharing capacity: %d on time, %d queued", q.onTime, len(q.queue))
	}
	// a request is not served in its arrival tick, only from the next one
	q = newInferScore(2, 10)
	q.arrive(3, []float64{1})
	q.serve(3, 100)
	if q.onTime != 0 {
		t.Fatal("served in its arrival tick")
	}
	q.serve(4, 100)
	if q.onTime != 1 {
		t.Fatal("not served in the tick after its arrival")
	}
}

// The run stops in tick 4 (budget): served 3 of the 4 requests so far; the
// one queued and the 5 of ticks 4..8 the run never read are missed.
func TestInferScoreEarlyStop(t *testing.T) {
	arr := map[int][]float64{0: {1}, 1: {1}, 2: {1}, 3: {1}}
	q := runScore(2, 10, 4, constCap(5), arr)
	q.finish(5)
	wantScore(t, "early stop", q, 9, 3)
	// calls after finish change nothing
	q.serve(5, 100)
	q.arrive(5, []float64{1})
	q.finish(7)
	wantScore(t, "after finish", q, 9, 3)
}

// Requests whose target ticks end after the horizon are not counted: horizon 10,
// target 2: tick 8 counts, ticks 9 and 10 do not. Default: ticks 0..720 of 750.
func TestInferScoreLastTicks(t *testing.T) {
	q := runScore(2, 10, 11, constCap(5), map[int][]float64{8: {1}, 9: {1}, 10: {1}})
	q.finish(0)
	wantScore(t, "last target ticks", q, 1, 1)
	// tick 8 served only in tick 10, the last of the run: on time
	q = runScore(2, 10, 11, func(t int) float64 {
		if t == 10 {
			return 5
		}
		return 0
	}, map[int][]float64{8: {1}})
	q.finish(0)
	wantScore(t, "served in the last tick", q, 1, 1)
	if got := newInferScore(int(inferLatencyTargetTicks), 750).lastCounted(); got != 720 {
		t.Fatalf("last counted tick %d, want 720", got)
	}
}

// Ticks without requests count neither way, and no request at all scores 0.
func TestInferScoreEmptyWindows(t *testing.T) {
	capAt := func(t int) float64 {
		if t == 1 || t == 21 {
			return 5
		}
		return 0
	}
	q := runScore(2, 30, 31, capAt, map[int][]float64{0: {1}, 20: {1}})
	q.finish(0)
	wantScore(t, "idle ticks", q, 2, 2)
	q = runScore(2, 30, 31, constCap(5), nil)
	q.finish(0)
	wantScore(t, "no request", q, 0, 0)
	if q.allOnTime() {
		t.Fatal("no request passes")
	}
}

// The trace cursor: a fixed window per tick, and an empty window restarts at
// the first row. Rows at +0 s, +1 s and +13 s with 6 s windows: [0,6] has 2,
// [6,12] none (restart), [0,6] 2, ... the row at +13 s is never read.
func TestCountTraceRequestsEmptyWindows(t *testing.T) {
	csv := "TIMESTAMP,ContextTokens,GeneratedTokens\n" +
		"2024-05-10 00:00:00.000000+00:00,100,1\n" +
		"2024-05-10 00:00:01.000000+00:00,100,1\n" +
		"2024-05-10 00:00:13.000000+00:00,100,1\n"
	tbl, err := TG.LoadAzureLLMCSVFromReader(strings.NewReader(csv), 0)
	if err != nil {
		t.Fatal(err)
	}
	first, _ := tbl.ByIdx(0)
	start := first.Stamp
	step := 6 * time.Second
	if n := countTraceRequests(tbl, start, start, step, 0, 3); n != 4 {
		t.Fatalf("4 ticks from the start: %d requests, want 4", n)
	}
	if n := countTraceRequests(tbl, start.Add(step), start, step, 5, 6); n != 2 {
		t.Fatalf("from an empty window: %d requests, want 2", n)
	}
	if n := countTraceRequests(tbl, start, start, step, 7, 6); n != 0 {
		t.Fatalf("no ticks: %d requests", n)
	}
}

package fsms

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// waitForEAUp blocks until the event listener reports that the exchange agent
// is up. Returns false if ctx is cancelled.
func waitForEAUp(ctx context.Context, up *atomic.Bool) bool {
	if up.Load() {
		return true
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-ticker.C:
			if up.Load() {
				return true
			}
		}
	}
}

const simulationStartBarrierEnv = "LFC_SIMULATION_START_BARRIER"

// waitForWorkloadStart prevents application initialization time from deciding
// who reaches the market first. Experiment orchestration releases every app in
// a run through one shared marker; the seeded per-app delay is applied only
// after that release and before any workload or grow action.
func waitForWorkloadStart(ctx context.Context, startDelay time.Duration) bool {
	_, ok := waitForWorkloadStartAt(ctx, startDelay)
	return ok
}

// waitForWorkloadStartAt is waitForWorkloadStart that also returns the wall
// time at which this tenant's tick 0 begins: the shared release time plus the
// seeded start delay. The release time is the barrier file's modification time
// (set once by the orchestrator on the host, so every tenant of a run reads the
// same instant), not the moment this container happened to notice the file;
// without a barrier it is the current time. Tenants pace their ticks from this
// origin (see tickClock), so all tenants of a run share one tick grid.
func waitForWorkloadStartAt(ctx context.Context, startDelay time.Duration) (time.Time, bool) {
	origin := time.Now()
	barrier := strings.TrimSpace(os.Getenv(simulationStartBarrierEnv))
	if barrier != "" {
		serviceName := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
		if serviceName == "" {
			log.Printf("[simulation-start] %s requires OTEL_SERVICE_NAME", simulationStartBarrierEnv)
			return time.Time{}, false
		}
		readyMarker := barrier + ".ready." + serviceName
		if err := os.WriteFile(readyMarker, nil, 0o600); err != nil {
			log.Printf("[simulation-start] cannot publish readiness %s: %v", readyMarker, err)
			return time.Time{}, false
		}
		log.Printf("[simulation-start] ready at %s", readyMarker)
		log.Printf("[simulation-start] waiting for barrier %s", barrier)
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			if fi, err := os.Stat(barrier); err == nil {
				origin = barrierReleaseTime(fi.ModTime(), time.Now())
				break
			} else if !os.IsNotExist(err) {
				log.Printf("[simulation-start] cannot inspect barrier %s: %v", barrier, err)
				return time.Time{}, false
			}
			select {
			case <-ctx.Done():
				return time.Time{}, false
			case <-ticker.C:
			}
		}
		log.Printf("[simulation-start] barrier released at %s", origin.Format(time.RFC3339Nano))
	}

	start := origin.Add(max(startDelay, 0))
	if wait := time.Until(start); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return time.Time{}, false
		case <-timer.C:
		}
	}
	return start, true
}

// barrierReleaseTime trusts the barrier's mtime as the shared release instant
// only when it is plausible (not in the future, and at most a few seconds old:
// tenants poll the marker every 50 ms); otherwise it falls back to now.
func barrierReleaseTime(mtime, now time.Time) time.Time {
	if mtime.After(now) || now.Sub(mtime) > 5*time.Second {
		return now
	}
	return mtime
}

// simTickPeriodEnv sets the wall-clock length of one simulated tick for every
// tenant (default 100 ms: "Application simulators advance in 100 ms steps",
// paper appendix). One tick is 6 s of application time for every tenant model
// (trace replay, cold starts, deadlines are all counted in ticks).
const simTickPeriodEnv = "LFC_SIM_TICK_MS"

func simTickPeriod() time.Duration {
	ms := bidEnvFloat(simTickPeriodEnv, 100.0)
	if ms <= 0 {
		ms = 100.0
	}
	return time.Duration(ms * float64(time.Millisecond))
}

// appStartDelay is a tenant's start delay: the seeded delay every tenant has
// (seededSeconds) plus, if <PREFIX>_APP_START_TICK is set (BATCH, TRAIN,
// INFER), that many ticks. Off by default: unset or <= 0 adds nothing. A
// tenant's tick 0, deadline and horizon count from its own start, so a tenant
// started late arrives in a running market with its whole job ahead of it.
func appStartDelay(prefix string, seededSeconds int) time.Duration {
	d := time.Duration(seededSeconds) * time.Second
	if ticks := int(bidEnvFloat(prefix+"_APP_START_TICK", 0)); ticks > 0 {
		log.Printf("[simulation-start] %s_APP_START_TICK=%d: starting %d ticks late", prefix, ticks, ticks)
		d += time.Duration(ticks) * simTickPeriod()
	}
	return d
}

// tickClock paces a simulator loop on a fixed grid: tick k ends at
// origin + (k+1)*period. Work done inside a tick does not stretch it, and a
// tick that overruns is caught up by not sleeping, so every tenant advances
// the same number of ticks per second of wall time from the same origin.
type tickClock struct {
	origin  time.Time
	period  time.Duration
	ticks   int64
	overrun int64
	now     func() time.Time
	sleep   func(time.Duration)
}

func newTickClock(origin time.Time, period time.Duration) *tickClock {
	return &tickClock{origin: origin, period: period, now: time.Now, sleep: time.Sleep}
}

// wait blocks until the end of the current tick and advances the clock by
// one tick. It returns how late the tick ended (0 when on time).
func (c *tickClock) wait() time.Duration {
	c.ticks++
	end := c.origin.Add(time.Duration(c.ticks) * c.period)
	d := end.Sub(c.now())
	if d > 0 {
		c.sleep(d)
		return 0
	}
	c.overrun++
	if c.overrun == 1 || c.overrun%100 == 0 {
		log.Printf("[tick-clock] tick %d ended %v late (%d late ticks so far)", c.ticks, -d, c.overrun)
	}
	return -d
}

// sortedNodeNames is the held-node set in name order, for loops whose result
// depends on the order (which node is released first, float sums).
func sortedNodeNames(nodes map[string]NodeInfo) []string {
	names := make([]string, 0, len(nodes))
	for n := range nodes {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

type NodeInfo struct {
	Span       trace.Span
	ScaleOutID int
	ScaleUpID  int
	SocketID   int
	NumaID     int
}

type Cluster struct {
	nodes map[string]NodeInfo
	next  struct {
		scaleOut int
		scaleUp  int
		socket   int
		numa     int
	}
}

func (c *Cluster) nextScaleOut() int { id := c.next.scaleOut; c.next.scaleOut++; return id }
func (c *Cluster) nextScaleUp() int  { id := c.next.scaleUp; c.next.scaleUp++; return id }
func (c *Cluster) nextSocket() int   { id := c.next.socket; c.next.socket++; return id }
func (c *Cluster) nextNuma() int     { id := c.next.numa; c.next.numa++; return id }

type Simulator interface {
	Profiled_marginal_util_availability(EA.NodeSpec, string) (base_val float64, new_val float64)
	Profiled_marginal_util_tput(EA.NodeSpec, string) (base_val float64, new_val float64)

	// Checkpointing Helpers
	Time_till_next_checkpoint(EA.NodeSpec) float64
	Time_since_last_checkpoint(EA.NodeSpec) float64

	// Redundancy Helpers
	In_redundant_buffer_zone(EA.NodeSpec) bool

	// General Helpers
	Cold_start_time(EA.NodeSpec) float64 // in minutes
}

func PrintJobStats(st int64, et int64, wd float64, slop bool, slor float64) {
	PrintJobStatsWithDetails(st, et, wd, slop, slor, nil)
}

func PrintJobStatsWithDetails(st int64, et int64, wd float64, slop bool, slor float64, details map[string]any) {
	jobStats := map[string]any{
		"start_time": st,
		"exec_time":  et,
		"work_done":  wd,
		"slo_pass":   slop,
		"slo_rate":   slor,
	}
	for key, value := range details {
		jobStats[key] = value
	}
	out, err := json.Marshal(jobStats)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(out))
}

type OrderBooksRequestItem struct {
	Locality string `json:"locality"`
	RelTo    string `json:"relTo"`
}

type GrowRequestItem struct {
	NodeType string `json:"NodeType"`
	Locality string `json:"locality"`
	RelTo    string `json:"relTo"`
}

type ShrinkRequestItem struct {
	NodeType string `json:"NodeType"`
	// Note: omitted in JSON for shrink; add fields here if your server *requires*
	// empty strings instead of omission: `json:"locality"` / `json:"relTo"`.
	Locality string `json:"locality,omitempty"`
	RelTo    string `json:"relTo,omitempty"`
}

type EAClient struct {
	BaseURL             string // e.g. "http://localhost:8080"
	PASSTHROUGH_BaseURL string
	HTTP                *http.Client // optional; if nil, a sane default is used
}

func NewEAClient(baseURL string) *EAClient {
	return &EAClient{
		BaseURL:             baseURL,
		PASSTHROUGH_BaseURL: "http://exchange_app:4000",
		HTTP: &http.Client{
			Timeout:   30 * time.Second,
			Transport: otelhttp.NewTransport(http.DefaultTransport),
		},
	}
}

func (c *EAClient) GetBooks(ctx context.Context, nodeType, locality, relTo string) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "get_books",
		trace.WithAttributes(
			attribute.String("instrument", nodeType),
			attribute.String("locality", locality),
			attribute.String("relTo", relTo),
		),
	)
	defer span.End()
	payload := OrderBooksRequestItem{
		Locality: locality,
		RelTo:    relTo,
	}
	return c.PASSTHROUGH_getJSON(rctx, "/order-books/"+nodeType, payload)
}

func (c *EAClient) Grow(ctx context.Context, nodeType, locality, relTo string) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "grow",
		trace.WithAttributes(
			attribute.String("instrument", nodeType),
			attribute.String("locality", locality),
			attribute.String("relTo", relTo),
		),
	)
	defer span.End()
	payload := []GrowRequestItem{{
		NodeType: nodeType,
		Locality: locality,
		RelTo:    relTo,
	}}
	return c.postJSON(rctx, "/grow", payload)
}

func (c *EAClient) Shrink(ctx context.Context, nodeType string) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "shrink",
		trace.WithAttributes(
			attribute.String("instrument", nodeType),
		),
	)
	defer span.End()
	log.Printf("[simulator] shrinking node: %s", nodeType)
	payload := []ShrinkRequestItem{{
		NodeType: nodeType,
	}}
	return c.postJSON(rctx, "/shrink", payload)
}

// OpenBuys asks the EA how many of this tenant's grow requests are still
// alive (queued in the EA or resting at the market).
func (c *EAClient) OpenBuys(ctx context.Context) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/open-buys", nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	var n int
	if err := json.NewDecoder(resp.Body).Decode(&n); err != nil {
		return 0, err
	}
	return n, nil
}

// OpenBuysByType asks the EA which machine types this tenant still has grow
// requests for (queued in the EA or resting at the market), and how many.
func (c *EAClient) OpenBuysByType(ctx context.Context) (map[string]int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/open-buys-by-type", nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	out := map[string]int{}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

// typesToRequest returns, in the order of `wanted` (a multiset of machine
// types), the requests not already covered by an open request of the same
// type. Open requests are kept: in FCFS a waiting request holds its place in
// the queue, so a tenant that still wants a type never cancels and re-requests
// it; it only adds requests for types it has none waiting for.
func typesToRequest(wanted []string, open map[string]int) []string {
	left := map[string]int{}
	for t, n := range open {
		left[machTypeOf(t)] += n
	}
	var out []string
	for _, t := range wanted {
		mt := machTypeOf(t)
		if left[mt] > 0 {
			left[mt]--
			continue
		}
		out = append(out, t)
	}
	return out
}

func sumCounts(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += max(v, 0)
	}
	return n
}

// pendingGrowTimeoutTicks bounds how long a tenant counts a grow request as
// pending without hearing back (fill or refusal). It matches train's
// growIntentTimeoutTicks (40, above every cold start but batch's).
const pendingGrowTimeoutTicks = 40

// releasePendingGrows is the pending-grow bookkeeping shared by tenants that
// count outstanding grow requests: after pendingGrowTimeoutTicks without a
// fill or refusal, the count is cut to the number of requests the EA still
// holds (queued or resting at the market). Requests that are still waiting
// keep their place (an FCFS queue position is not given up); requests that
// were lost or refused stop blocking further growth.
func releasePendingGrows(pending, openBuys int) int {
	if openBuys < 0 {
		openBuys = 0
	}
	return min(pending, openBuys)
}

// StepEA runs one step of the tenant's EA main loop and returns when it is
// done (EA StepDriven mode). Tenants call it once per tick, at the end of the
// tick's work and while still holding their state lock, so the EA prices and
// decides on the state of that finished tick and node events it causes are
// applied before the next tick, in every run.
func (c *EAClient) StepEA(ctx context.Context) {
	if _, err := c.postJSON(ctx, "/step", struct{}{}); err != nil {
		log.Printf("[simulator] EA step failed: %v", err)
	}
}

func (c *EAClient) CancelOpenOrders(ctx context.Context) ([]byte, error) {
	rctx, span := EA.Tracer.Start(ctx, "coo")
	defer span.End()
	log.Printf("[simulator] cancelling open orders:")
	return c.postJSON(rctx, "/coo", struct{}{})
}

func (c *EAClient) postJSON(ctx context.Context, path string, body any) ([]byte, error) {
	bs, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(bs))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, respBody)
	}
	return respBody, nil
}

func (c *EAClient) PASSTHROUGH_getJSON(ctx context.Context, path string, body any) ([]byte, error) {
	bs, err := json.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("marshal json: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.PASSTHROUGH_BaseURL+path, bytes.NewReader(bs))
	if err != nil {
		return nil, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("do request: %w", err)
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, respBody)
	}
	return respBody, nil
}

// planHoldTicks: ticks to finish `work` at `rate`, capped by `limit` (>= 1).
func planHoldTicks(work, rate float64, limit int) int {
	limit = max(limit, 1)
	if rate <= 0 {
		return limit
	}
	return max(1, min(limit, int(math.Ceil(max(work, 0)/rate))))
}

// drainSet remembers the nodes a finished tenant has asked to release, so
// that each is asked once. A node is recorded
// only after a successful request; a failed one is retried on the next call.
type drainSet struct {
	asked  map[string]struct{}
	failed map[string]int // failed requests per node not yet asked (log rate)
}

// shrinkAll asks the market to release every held node not yet asked and
// records it. Done/TimedOut call it once (a failure there is fatal); the
// finished states call it every tick with fatal=false, so a
// node that fills after Done -- a waiting FCFS claim served, or a resting
// lfc bid hit, between the EA's listOrders and its cancel -- is released
// instead of keeping the tenant in *_waiting_for_cluster_drain until the
// harness timeout. A failed request is retried on the next tick and logged
// at most every 10 attempts.
func (d *drainSet) shrinkAll(ctx context.Context, api *EAClient, nodes map[string]NodeInfo, tag string, fatal bool) {
	if d.asked == nil {
		d.asked = map[string]struct{}{}
		d.failed = map[string]int{}
	}
	for _, k := range sortedNodeNames(nodes) {
		if _, asked := d.asked[k]; asked {
			continue
		}
		if d.failed[k] == 0 {
			log.Printf("[%s] shrinking node: %s", tag, k)
		}
		if _, err := api.Shrink(ctx, k); err != nil {
			if fatal {
				log.Fatalf("shrink failed: %v", err)
			}
			if d.failed[k]%10 == 0 {
				log.Printf("[%s] shrink of late node %s failed (attempt %d), retrying each tick: %v", tag, k, d.failed[k]+1, err)
			}
			d.failed[k]++
			continue
		}
		delete(d.failed, k)
		d.asked[k] = struct{}{}
	}
}

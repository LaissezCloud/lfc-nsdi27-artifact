package fsms

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	defaultReconfigRuntimeScale = 1.0
	defaultReconfigPricingScale = 1.0
	defaultTrainTopologyAware   = false
)

type appTraceEvent struct {
	Ts      int64  `json:"ts"`
	Event   string `json:"event"`
	Machine string `json:"machine,omitempty"`
	Reason  string `json:"reason,omitempty"`
}

func reconfigScaleFromEnv(name string, def float64) float64 {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	parsed, err := strconv.ParseFloat(raw, 64)
	if err != nil || parsed < 0 {
		log.Printf("[reconfig] invalid %s=%q; using default %.3f", name, raw, def)
		return def
	}
	return parsed
}

func runtimeReconfigScale() float64 {
	return reconfigScaleFromEnv("LFC_RECONFIG_RUNTIME_SCALE", defaultReconfigRuntimeScale)
}

func pricingReconfigScale() float64 {
	return reconfigScaleFromEnv("LFC_RECONFIG_PRICING_SCALE", defaultReconfigPricingScale)
}

func boolFlagFromEnv(name string, def bool) bool {
	raw := strings.TrimSpace(strings.ToLower(os.Getenv(name)))
	if raw == "" {
		return def
	}
	switch raw {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	default:
		log.Printf("[flags] invalid %s=%q; using default %t", name, raw, def)
		return def
	}
}

func trainTopologyAware() bool {
	return boolFlagFromEnv("LFC_TRAIN_TOPOLOGY_AWARE", defaultTrainTopologyAware)
}

func scaledReconfigTicks(baseTicks float64, scale float64) int {
	if baseTicks <= 0 || scale <= 0 {
		return 0
	}
	ticks := int(math.Ceil(baseTicks * scale))
	if ticks < 1 {
		ticks = 1
	}
	return ticks
}

func nodeBaseType(instrument string) string {
	if idx := strings.Index(instrument, "_"); idx != -1 {
		return instrument[:idx]
	}
	return instrument
}

type runtimeReconfigTracker struct {
	active map[string]int
}

func newRuntimeReconfigTracker() runtimeReconfigTracker {
	return runtimeReconfigTracker{active: make(map[string]int)}
}

func (t *runtimeReconfigTracker) ensure() {
	if t.active == nil {
		t.active = make(map[string]int)
	}
}

func (t *runtimeReconfigTracker) start(machine string, duration int, reason string) bool {
	if duration <= 0 {
		return false
	}
	t.ensure()
	t.active[machine] = duration
	logAppTraceEvent("reconfig_start", machine, reason)
	return true
}

func (t *runtimeReconfigTracker) end(machine, reason string) bool {
	t.ensure()
	if _, ok := t.active[machine]; !ok {
		return false
	}
	delete(t.active, machine)
	logAppTraceEvent("reconfig_end", machine, reason)
	return true
}

func (t *runtimeReconfigTracker) tick(endReason string) []string {
	t.ensure()
	ended := make([]string, 0)
	for machine, remaining := range t.active {
		remaining--
		if remaining <= 0 {
			delete(t.active, machine)
			ended = append(ended, machine)
			continue
		}
		t.active[machine] = remaining
	}
	sort.Strings(ended)
	for _, machine := range ended {
		logAppTraceEvent("reconfig_end", machine, endReason)
	}
	return ended
}

func (t *runtimeReconfigTracker) hasActive() bool {
	return len(t.active) > 0
}

func (t *runtimeReconfigTracker) contains(machine string) bool {
	_, ok := t.active[machine]
	return ok
}

func (t *runtimeReconfigTracker) snapshot() []string {
	names := make([]string, 0, len(t.active))
	for machine := range t.active {
		names = append(names, machine)
	}
	sort.Strings(names)
	return names
}

func logAppTraceEvent(event, machine, reason string) {
	b, err := json.Marshal(appTraceEvent{
		Ts:      time.Now().UnixMilli(),
		Event:   event,
		Machine: machine,
		Reason:  reason,
	})
	if err != nil {
		log.Printf("[reconfig] failed to marshal app trace event %s for %s: %v", event, machine, err)
		return
	}
	fmt.Println(string(b))
}

// simTick is the wall-clock length of one simulator tick. It defaults to the
// historical 100ms; LFC_SIM_TICK (a Go duration, e.g. "1s") dilates simulated
// time for experiments whose policies need more wall time per tick (the LLM
// autoscalers). Deadlines, budgets and costs are all per tick, so a workload is
// identical in ticks at any tick length.
var simTick = simTickFromEnv()

const defaultSimTick = 100 * time.Millisecond

func simTickFromEnv() time.Duration {
	raw := strings.TrimSpace(os.Getenv("LFC_SIM_TICK"))
	if raw == "" {
		return defaultSimTick
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		log.Printf("[fsm] invalid LFC_SIM_TICK=%q; using %s", raw, defaultSimTick)
		return defaultSimTick
	}
	return d
}

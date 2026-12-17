package llmautoscaler

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The telemetry schema is the only channel between a workload and a
// telemetry-driven autoscaler agent. The workload encodes a TelemetryFrame into
// flat gauge points (exported over OTLP); the agent decodes the points of one
// export back into a frame. Encoding and decoding live together so the two
// sides cannot drift.
const (
	MetricSnapshotSequence = "lc.policy.snapshot_sequence"
	MetricTick             = "lc.app.tick"
	MetricPhase            = "lc.app.phase"            // {phase}=1
	MetricPlanAckPending   = "lc.app.plan_ack_pending" // 0|1
	MetricConfig           = "lc.app.config"           // {key}
	MetricWorkload         = "lc.app.metric"           // {key}
	MetricBudget           = "lc.app.budget"           // {key}
	MetricBudgetKind       = "lc.app.budget_kind"      // {kind}=1
	MetricLimit            = "lc.app.limit"            // {key}
	MetricProfile          = "lc.app.profile"          // {node_type,key}
	MetricHolding          = "lc.ea.holding"           // {node_id,...}=unit_spend_rate
	MetricOpenBid          = "lc.ea.open_bid"          // {order_id,node_type,locality,rel_to}=price
	MetricQuote            = "lc.market.quote"         // {node_type,locality,rel_to,side}=price

	ResourceApp     = "lc.app"
	ResourceProfile = "lc.profile"
)

// TelemetryMetricNames lists every gauge the schema uses.
var TelemetryMetricNames = []string{
	MetricSnapshotSequence, MetricTick, MetricPhase, MetricPlanAckPending, MetricConfig, MetricWorkload,
	MetricBudget, MetricBudgetKind, MetricLimit, MetricProfile, MetricHolding, MetricOpenBid, MetricQuote,
}

// OpenBid is an outstanding managed buy order. Its selector and price are what
// a plan must repeat in desired_bids to keep the order alive.
type OpenBid struct {
	OrderID  string  `json:"order_id"`
	NodeType string  `json:"node_type"`
	Locality string  `json:"locality,omitempty"`
	RelTo    string  `json:"rel_to,omitempty"`
	Price    float64 `json:"price"`
}

// TelemetryFrame is everything a workload exposes to its autoscaler agent.
type TelemetryFrame struct {
	App            string
	Profile        string
	Snapshot       Snapshot
	Tick           int
	Config         map[string]float64
	Metrics        map[string]float64 // un-namespaced workload metrics
	PlanAckPending bool
	OpenBids       []OpenBid
	MinBid         float64
	MaxBid         float64 // 0 means uncapped
	BudgetHorizon  BudgetHorizon
}

// Validation returns the rules the workload enforces for this frame.
func (f TelemetryFrame) Validation() ValidationConfig {
	return ValidationConfig{MinBidPrice: f.MinBid, MaxBidPrice: f.MaxBid, BudgetHorizon: f.BudgetHorizon}
}

type TelemetryPoint struct {
	Name  string
	Attrs map[string]string
	Value float64
}

func EncodeTelemetryFrame(f TelemetryFrame) []TelemetryPoint {
	s := f.Snapshot
	pts := []TelemetryPoint{
		{Name: MetricSnapshotSequence, Value: float64(s.Sequence)},
		{Name: MetricTick, Value: float64(f.Tick)},
		{Name: MetricPhase, Attrs: map[string]string{"phase": s.Workload.Phase}, Value: 1},
		{Name: MetricPlanAckPending, Value: boolValue(f.PlanAckPending)},
		{Name: MetricBudgetKind, Attrs: map[string]string{"kind": string(s.Budget.Kind), "currency": s.Budget.Currency}, Value: 1},
	}
	keyed := func(name string, values map[string]float64) {
		for _, key := range sortedKeys(values) {
			pts = append(pts, TelemetryPoint{Name: name, Attrs: map[string]string{"key": key}, Value: values[key]})
		}
	}
	keyed(MetricConfig, f.Config)
	keyed(MetricWorkload, f.Metrics)
	keyed(MetricBudget, map[string]float64{
		"remaining": s.Budget.Remaining, "current_spend_rate": s.Budget.CurrentSpendRate, "max_spend_rate": s.Budget.MaxSpendRate,
		"remaining_horizon_ticks": float64(s.Budget.RemainingHorizonTicks), "max_additional_commitment": s.Budget.MaxAdditionalCommitment,
	})
	keyed(MetricLimit, map[string]float64{"min_nodes": float64(s.MinNodes), "max_nodes": float64(s.MaxNodes), "min_bid": f.MinBid, "max_bid": f.MaxBid})
	pts = append(pts, TelemetryPoint{Name: MetricLimit, Attrs: map[string]string{"key": "budget_horizon", "horizon": horizonName(f.BudgetHorizon)}, Value: 1})
	for _, p := range s.Profiles {
		pts = append(pts, TelemetryPoint{Name: MetricProfile, Attrs: map[string]string{"node_type": p.NodeType, "key": "cold_start_ticks"}, Value: p.ColdStartTicks})
		for _, key := range sortedKeys(p.Metrics) {
			pts = append(pts, TelemetryPoint{Name: MetricProfile, Attrs: map[string]string{"node_type": p.NodeType, "key": key}, Value: p.Metrics[key]})
		}
	}
	for _, n := range s.Nodes {
		attrs := map[string]string{
			"node_id": n.ID, "node_type": n.Type, "ready": strconv.FormatBool(n.Ready), "protected": strconv.FormatBool(n.Protected),
			"checkpoint_safe": strconv.FormatBool(n.CheckpointSafe), "integrating": strconv.FormatBool(n.Integrating), "draining": strconv.FormatBool(n.Draining),
		}
		for k, v := range n.Topology {
			attrs["topo."+k] = v
		}
		pts = append(pts, TelemetryPoint{Name: MetricHolding, Attrs: attrs, Value: n.UnitSpendRate})
	}
	for _, b := range f.OpenBids {
		pts = append(pts, TelemetryPoint{Name: MetricOpenBid, Attrs: map[string]string{"order_id": b.OrderID, "node_type": b.NodeType, "locality": b.Locality, "rel_to": b.RelTo}, Value: b.Price})
	}
	for _, q := range s.Market {
		base := map[string]string{"node_type": q.NodeType, "locality": q.Locality, "rel_to": q.RelTo, "currency": q.Currency}
		pts = append(pts, TelemetryPoint{Name: MetricQuote, Attrs: withAttr(base, "side", "bid"), Value: q.BestBid})
		pts = append(pts, TelemetryPoint{Name: MetricQuote, Attrs: withAttr(base, "side", "ask"), Value: q.BestAsk})
	}
	return pts
}

// DecodeTelemetryFrame rebuilds a frame from the points of one export. App and
// Profile come from resource attributes and are supplied by the caller.
func DecodeTelemetryFrame(app, profile string, observedAt time.Time, pts []TelemetryPoint) (TelemetryFrame, error) {
	f := TelemetryFrame{App: app, Profile: profile, Config: map[string]float64{}, Metrics: map[string]float64{}}
	s := &f.Snapshot
	s.ObservedAt = observedAt
	s.Workload.Profile = profile
	profiles := map[string]*PerformanceProfile{}
	quotes := map[string]*MarketView{}
	var sawSequence, sawPhase bool
	for _, p := range pts {
		a := p.Attrs
		switch p.Name {
		case MetricSnapshotSequence:
			s.Sequence, sawSequence = uint64(p.Value), true
		case MetricTick:
			f.Tick = int(p.Value)
		case MetricPhase:
			if p.Value > 0 {
				s.Workload.Phase, sawPhase = a["phase"], true
			}
		case MetricPlanAckPending:
			f.PlanAckPending = p.Value > 0
		case MetricBudgetKind:
			s.Budget.Kind, s.Budget.Currency = BudgetKind(a["kind"]), a["currency"]
		case MetricConfig:
			f.Config[a["key"]] = p.Value
		case MetricWorkload:
			f.Metrics[a["key"]] = p.Value
		case MetricBudget:
			switch a["key"] {
			case "remaining":
				s.Budget.Remaining = p.Value
			case "current_spend_rate":
				s.Budget.CurrentSpendRate = p.Value
			case "max_spend_rate":
				s.Budget.MaxSpendRate = p.Value
			case "remaining_horizon_ticks":
				s.Budget.RemainingHorizonTicks = int(p.Value)
			case "max_additional_commitment":
				s.Budget.MaxAdditionalCommitment = p.Value
			}
		case MetricLimit:
			switch a["key"] {
			case "min_nodes":
				s.MinNodes = int(p.Value)
			case "max_nodes":
				s.MaxNodes = int(p.Value)
			case "min_bid":
				f.MinBid = p.Value
			case "max_bid":
				f.MaxBid = p.Value
			case "budget_horizon":
				if h, err := ParseBudgetHorizon(a["horizon"]); err == nil {
					f.BudgetHorizon = h
				}
			}
		case MetricProfile:
			prof := profiles[a["node_type"]]
			if prof == nil {
				prof = &PerformanceProfile{NodeType: a["node_type"], Metrics: map[string]float64{}}
				profiles[a["node_type"]] = prof
			}
			if a["key"] == "cold_start_ticks" {
				prof.ColdStartTicks = p.Value
			} else {
				prof.Metrics[a["key"]] = p.Value
			}
		case MetricHolding:
			n := NodeView{ID: a["node_id"], Type: a["node_type"], Ready: a["ready"] == "true", Protected: a["protected"] == "true",
				CheckpointSafe: a["checkpoint_safe"] == "true", Integrating: a["integrating"] == "true", Draining: a["draining"] == "true", UnitSpendRate: p.Value}
			for k, v := range a {
				if topo, ok := strings.CutPrefix(k, "topo."); ok {
					if n.Topology == nil {
						n.Topology = map[string]string{}
					}
					n.Topology[topo] = v
				}
			}
			s.Nodes = append(s.Nodes, n)
		case MetricOpenBid:
			f.OpenBids = append(f.OpenBids, OpenBid{OrderID: a["order_id"], NodeType: a["node_type"], Locality: a["locality"], RelTo: a["rel_to"], Price: p.Value})
		case MetricQuote:
			key := a["node_type"] + "\x00" + a["locality"] + "\x00" + a["rel_to"]
			q := quotes[key]
			if q == nil {
				q = &MarketView{NodeType: a["node_type"], Locality: a["locality"], RelTo: a["rel_to"], Currency: a["currency"]}
				quotes[key] = q
			}
			if a["side"] == "bid" {
				q.BestBid = p.Value
			} else {
				q.BestAsk = p.Value
			}
		}
	}
	if !sawSequence || !sawPhase {
		return f, errors.New("telemetry export is missing snapshot sequence or phase")
	}
	for _, key := range sortedKeys(profiles) {
		s.Profiles = append(s.Profiles, *profiles[key])
	}
	for _, key := range sortedKeys(quotes) {
		s.Market = append(s.Market, *quotes[key])
	}
	sort.Slice(s.Nodes, func(i, j int) bool { return s.Nodes[i].ID < s.Nodes[j].ID })
	sort.Slice(f.OpenBids, func(i, j int) bool { return f.OpenBids[i].OrderID < f.OpenBids[j].OrderID })
	s.Workload.Metrics = make(map[string]float64, len(f.Metrics))
	for k, v := range f.Metrics {
		s.Workload.Metrics[fmt.Sprintf("%s.%s", profile, k)] = v
	}
	for _, b := range f.OpenBids {
		s.Pending = append(s.Pending, PendingAction{ID: b.OrderID, Action: "buy", NodeType: b.NodeType, Count: 1})
	}
	return f, nil
}

func horizonName(h BudgetHorizon) string {
	if h == HorizonDeadline {
		return "deadline"
	}
	return string(h)
}

func boolValue(v bool) float64 {
	if v {
		return 1
	}
	return 0
}

func withAttr(base map[string]string, k, v string) map[string]string {
	out := make(map[string]string, len(base)+1)
	for bk, bv := range base {
		out[bk] = bv
	}
	out[k] = v
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

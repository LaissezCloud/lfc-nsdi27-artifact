package policyadapter

import (
	"context"
	"log"
	"sync"
	"time"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// FrameConfig carries the identity and bid limits a workload advertises to its agent.
type FrameConfig struct {
	App           string
	Profile       string
	MinBid        float64
	MaxBid        float64
	BudgetHorizon llmautoscaler.BudgetHorizon
}

// Frame joins the frozen snapshot with the workload's configured parameters,
// raw metrics, and outstanding managed bids.
func (s *SnapshotSource) Frame(ctx context.Context, cfg FrameConfig) (llmautoscaler.TelemetryFrame, error) {
	snapshot, err := s.Snapshot(ctx)
	if err != nil {
		return llmautoscaler.TelemetryFrame{}, err
	}
	view := s.Sim.PolicyView()
	state := s.Agent.MarketStateSnapshot()
	bids := make([]llmautoscaler.OpenBid, 0, len(state.Orders))
	for _, order := range state.Orders {
		if order.Info.Side != "BUY" || order.Info.Type != "LIMIT" {
			continue
		}
		bids = append(bids, llmautoscaler.OpenBid{OrderID: order.ID, NodeType: order.Info.Instrument, Locality: order.Info.Locality, RelTo: order.Info.RelativeTo, Price: order.Info.Price})
	}
	return llmautoscaler.TelemetryFrame{App: cfg.App, Profile: cfg.Profile, Snapshot: snapshot, Tick: view.Tick, Config: view.Config,
		Metrics: view.Metrics, PlanAckPending: view.PlanAckPending, OpenBids: bids, MinBid: cfg.MinBid, MaxBid: cfg.MaxBid, BudgetHorizon: cfg.BudgetHorizon}, nil
}

// FrameFunc produces the current telemetry frame.
type FrameFunc func(context.Context) (llmautoscaler.TelemetryFrame, error)

// StartTelemetry refreshes the frame every interval in the background and
// exposes its encoded points as observable gauges. Collection never blocks on
// market HTTP calls; it reports the most recent successful frame.
func StartTelemetry(ctx context.Context, meter metric.Meter, frame FrameFunc, interval time.Duration) error {
	gauges := make(map[string]metric.Float64ObservableGauge, len(llmautoscaler.TelemetryMetricNames))
	observables := make([]metric.Observable, 0, len(llmautoscaler.TelemetryMetricNames))
	for _, name := range llmautoscaler.TelemetryMetricNames {
		g, err := meter.Float64ObservableGauge(name)
		if err != nil {
			return err
		}
		gauges[name] = g
		observables = append(observables, g)
	}
	var mu sync.RWMutex
	var points []llmautoscaler.TelemetryPoint
	refresh := func() {
		refreshCtx, cancel := context.WithTimeout(ctx, max(4*interval, 2*time.Second))
		defer cancel()
		f, err := frame(refreshCtx)
		if err != nil {
			log.Printf("[llm-telemetry] frame refresh failed: %v", err)
			return
		}
		encoded := llmautoscaler.EncodeTelemetryFrame(f)
		mu.Lock()
		points = encoded
		mu.Unlock()
	}
	if _, err := meter.RegisterCallback(func(_ context.Context, obs metric.Observer) error {
		mu.RLock()
		defer mu.RUnlock()
		for _, p := range points {
			attrs := make([]attribute.KeyValue, 0, len(p.Attrs))
			for k, v := range p.Attrs {
				attrs = append(attrs, attribute.String(k, v))
			}
			obs.ObserveFloat64(gauges[p.Name], p.Value, metric.WithAttributes(attrs...))
		}
		return nil
	}, observables...); err != nil {
		return err
	}
	refresh()
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				refresh()
			}
		}
	}()
	return nil
}

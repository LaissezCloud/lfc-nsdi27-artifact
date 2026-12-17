package llmautoscaler

import (
	"context"
	"errors"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	collectormetricspb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/grpc"
)

// Window is one decoded OTLP export from the workload.
type Window struct {
	Seq        uint64
	ReceivedAt time.Time
	Frame      TelemetryFrame
}

// TelemetryStore keeps a bounded history of decoded windows.
type TelemetryStore struct {
	mu       sync.RWMutex
	capacity int
	windows  []Window
	next     uint64
	notify   chan struct{}
}

func NewTelemetryStore(capacity int) *TelemetryStore {
	if capacity <= 0 {
		capacity = 64
	}
	return &TelemetryStore{capacity: capacity, notify: make(chan struct{}, 1)}
}

func (s *TelemetryStore) Add(receivedAt time.Time, frame TelemetryFrame) Window {
	s.mu.Lock()
	s.next++
	w := Window{Seq: s.next, ReceivedAt: receivedAt, Frame: frame}
	s.windows = append(s.windows, w)
	if len(s.windows) > s.capacity {
		s.windows = append([]Window(nil), s.windows[len(s.windows)-s.capacity:]...)
	}
	s.mu.Unlock()
	select {
	case s.notify <- struct{}{}:
	default:
	}
	return w
}

// Notify fires (coalesced) whenever a window is added.
func (s *TelemetryStore) Notify() <-chan struct{} { return s.notify }

func (s *TelemetryStore) Latest() (Window, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.windows) == 0 {
		return Window{}, false
	}
	return s.windows[len(s.windows)-1], true
}

// Recent returns up to n windows, oldest first.
func (s *TelemetryStore) Recent(n int) []Window {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if n > len(s.windows) {
		n = len(s.windows)
	}
	return append([]Window(nil), s.windows[len(s.windows)-n:]...)
}

// OTLPReceiver implements the OTLP metrics service for one workload.
type OTLPReceiver struct {
	collectormetricspb.UnimplementedMetricsServiceServer
	App   string // required resource attribute lc.app; empty accepts any
	Store *TelemetryStore
	Now   func() time.Time
}

func (r *OTLPReceiver) Export(_ context.Context, req *collectormetricspb.ExportMetricsServiceRequest) (*collectormetricspb.ExportMetricsServiceResponse, error) {
	now := time.Now
	if r.Now != nil {
		now = r.Now
	}
	for _, rm := range req.GetResourceMetrics() {
		res := stringAttrs(rm.GetResource().GetAttributes())
		app, profile := res[ResourceApp], res[ResourceProfile]
		if app == "" || (r.App != "" && app != r.App) {
			continue
		}
		points := otlpPoints(rm)
		if len(points) == 0 {
			continue // e.g. an export carrying only the simulator's own instruments
		}
		frame, err := DecodeTelemetryFrame(app, profile, now().UTC(), points)
		if err != nil {
			log.Printf("[otel-ingest] dropping export from %s: %v", app, err)
			continue
		}
		r.Store.Add(frame.Snapshot.ObservedAt, frame)
	}
	return &collectormetricspb.ExportMetricsServiceResponse{}, nil
}

func otlpPoints(rm *metricspb.ResourceMetrics) []TelemetryPoint {
	var points []TelemetryPoint
	for _, sm := range rm.GetScopeMetrics() {
		for _, m := range sm.GetMetrics() {
			if !strings.HasPrefix(m.GetName(), "lc.") {
				continue
			}
			var dps []*metricspb.NumberDataPoint
			switch data := m.GetData().(type) {
			case *metricspb.Metric_Gauge:
				dps = data.Gauge.GetDataPoints()
			case *metricspb.Metric_Sum:
				dps = data.Sum.GetDataPoints()
			}
			for _, dp := range dps {
				value := dp.GetAsDouble()
				if _, ok := dp.GetValue().(*metricspb.NumberDataPoint_AsInt); ok {
					value = float64(dp.GetAsInt())
				}
				points = append(points, TelemetryPoint{Name: m.GetName(), Attrs: stringAttrs(dp.GetAttributes()), Value: value})
			}
		}
	}
	return points
}

func stringAttrs(kvs []*commonpb.KeyValue) map[string]string {
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[kv.GetKey()] = kv.GetValue().GetStringValue()
	}
	return out
}

// ServeOTLP serves the receiver on listen until ctx is cancelled.
func ServeOTLP(ctx context.Context, listen string, receiver *OTLPReceiver) error {
	lis, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	return serveOTLPListener(ctx, lis, receiver)
}

func serveOTLPListener(ctx context.Context, lis net.Listener, receiver *OTLPReceiver) error {
	server := grpc.NewServer()
	collectormetricspb.RegisterMetricsServiceServer(server, receiver)
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	if err := server.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

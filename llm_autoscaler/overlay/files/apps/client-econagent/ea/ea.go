package ea

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"sort"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// EA is the engine instance.
type EA struct {
	opts  Options
	cli   *http.Client
	state persisted

	growQ  *safeQueue
	shrkQ  *safeQueue
	pokeCh chan struct{}

	ctx  context.Context
	stop context.CancelFunc

	holdMu   sync.RWMutex
	Holdings map[string]HeldNode

	eventCh     chan []byte
	listenerMu  sync.Mutex
	hasListener bool

	orderMu      sync.RWMutex
	orderDetail  map[string]OrderInfo
	planMu       sync.Mutex
	appliedPlans map[string]uint64
}

// FromFlags constructs Options from command-line flags.
// Apps may also construct Options manually.
func FromFlags(reg Registry) Options {
	var (
		server = flag.String("market", "localhost:4000", "Market server host:port (no scheme)")
		app    = flag.String("app", "myapp", "App (docker container) name")
		tick   = flag.Duration("tick", 3*time.Second, "Main loop tick interval")
		tout   = flag.Duration("timeout", 90*time.Second, "TTL for grow/shrink queue items")
		state  = flag.String("state", "./ea_state.json", "Path to persist app/trading IDs")
	)
	flag.Parse()
	return Options{
		ServerName:   *server,
		ReqTimeout:   *tout,
		AppName:      *app,
		TickInterval: *tick,
		StatePath:    *state,
		AppRegistry:  reg,
	}
}

// New creates the EA, performs app registration (or loads cached IDs), and returns a running instance.
func New(parent context.Context, opts Options) (*EA, error) {
	dashboardDefaults(&opts)
	if opts.AppRegistry.CalcPrice == nil {
		return nil, errors.New("AppRegistry.CalcPrice must be provided")
	}
	ctx, cancel := context.WithCancel(parent)
	ea := &EA{
		opts:         opts,
		cli:          &http.Client{Timeout: 15 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)},
		growQ:        newQueue(),
		shrkQ:        newQueue(),
		pokeCh:       make(chan struct{}, 1),
		ctx:          ctx,
		stop:         cancel,
		Holdings:     make(map[string]HeldNode),
		eventCh:      make(chan []byte, 64),
		orderDetail:  make(map[string]OrderInfo),
		appliedPlans: make(map[string]uint64),
	}
	if err := ea.ensureIDs(); err != nil {
		cancel()
		return nil, err
	}
	go ea.run()
	return ea, nil
}

// Stop shuts down the EA.
func (e *EA) Stop() {
	e.ClearOpenOrders()
	e.stop()
}

// Handler returns an http.Handler that exposes EA's HTTP endpoints.
func (e *EA) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/grow", e.handleEnqueue(e.growQ))
	mux.HandleFunc("/shrink", func(w http.ResponseWriter, r *http.Request) {
		e.handleEnqueue(e.shrkQ)(w, r)
	})
	mux.HandleFunc("/coo", func(w http.ResponseWriter, _ *http.Request) {
		e.ClearOpenOrders()
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("/grow-success", e.handleGrowSuccess())
	mux.HandleFunc("/shrink-success", e.handleShrinkSuccess())
	mux.HandleFunc("/events", e.handleEvents())
	mux.HandleFunc("/spend", e.handleSpendReq())
	return otelhttp.NewHandler(
		mux,
		"",
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	)
}

// Serve starts an internal HTTP server on addr (e.g., ":8080").
func (e *EA) Serve(addr string) *http.Server {
	srv := &http.Server{Addr: addr, Handler: e.Handler()}
	go func() {
		_ = srv.ListenAndServe()
	}()
	return srv
}

// BillingSnapshot computes the current spend rate based on holdings.
func (e *EA) BillingSnapshot() float64 {
	e.holdMu.RLock()
	defer e.holdMu.RUnlock()
	spendRate := 0.0
	for _, hn := range e.Holdings {
		// Can't be -1 because if you own it, at least the cloud will have a price to bid for it
		spendRate += hn.ob.BestBid
	}
	return spendRate
}

// Billing_snapshot is kept for backward compatibility.
func (e *EA) Billing_snapshot() float64 {
	return e.BillingSnapshot()
}

func (e *EA) holdingsSnapshot() []string {
	e.holdMu.RLock()
	defer e.holdMu.RUnlock()
	snapshot := make([]string, 0, len(e.Holdings))
	for node, held := range e.Holdings {
		protectedFor := time.Until(held.protectUntil)
		if protectedFor < 0 {
			protectedFor = 0
		}
		snapshot = append(snapshot, fmt.Sprintf("%s{bid=%.3f,ask=%.3f,shrk=%t,prot_ms=%d}", node, held.ob.BestBid, held.ob.BestAsk, held.shrkInProg, protectedFor.Milliseconds()))
	}
	sort.Strings(snapshot)
	return snapshot
}

func (e *EA) logHoldingsSnapshot(reason string) {
	holdings := e.holdingsSnapshot()
	log.Printf("[ea state] app=%s reason=%s holdings=%v", e.opts.AppName, reason, holdings)
}

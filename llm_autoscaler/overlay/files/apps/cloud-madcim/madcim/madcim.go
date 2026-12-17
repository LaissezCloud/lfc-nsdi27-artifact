// Package ea provides a reusable EconAgent (MD) that any app can embed.
// Apps supply their own calcPrice function via a small registry interface.
//
// Features
// - Flag-driven Options (server name, timeouts, app name, tick interval)
// - Persistent app + trading account IDs (JSON file on disk)
// - HTTP endpoints /grow and /shrink to enqueue requests safely (non-lossy)
// - Main loop kicks on ticker or when queues receive new items
// - Grow: computes price via app calcPrice and submits BUY LIMIT bids
// - Shrink: submits SELL MARKET orders (price 0)
// - Re-prices existing BUY LIMIT orders by consulting order books and calcPrice
//
// NOTE: The module assumes the market REST API as described in the prompt.
// Adjust field names if your market service differs.
package madcim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

var Tracer trace.Tracer

// ===== Types =====

type Options struct {
	ServerName   string        // base host:port (e.g., market:4000 without scheme)
	ReqTimeout   time.Duration // timeout for processing queued grow/shrink items
	AppName      string        // docker container name (app name)
	TickInterval time.Duration // how often to kick the main loop
	StatePath    string        // path for persistent state (default ./ea_state.json)
	AppRegistry  Registry      // app-supplied function set
}

// Registry holds app-specific callbacks.
// calcPrice has access to NodeSpec and OrderBook and returns a BUY limit price.
type Registry struct {
	CalcPrice func(node NodeSpec, book OrderBook, growShrink string) float64
}

// NodeSpec describes a desired node to grow/shrink.
type NodeSpec struct {
	NodeType string         `json:"NodeType"`
	Locality string         `json:"locality"`
	RelTo    string         `json:"relTo"`
	Meta     map[string]any `json:"meta"`
}

// queued wraps NodeSpec with arrival time for TTL enforcement.
type queued struct {
	node      NodeSpec
	arrivedAt time.Time
}

// OrderBook mirrors the market response for an instrument.
type OrderBook struct {
	BestBid float64 `json:"BestBidPrice"`
	BestAsk float64 `json:"BestAskPrice"`
}

// TradeOrder represents an outstanding order from the market.
type TradeOrder struct {
	PubID        string  `json:"order_pub_id"`
	Instrument   string  `json:"instrument_name"`
	Side         string  `json:"order_side"` // BUY/SELL
	Type         string  `json:"order_type"` // LIMIT/MARKET
	Price        float64 `json:"price"`
	Amount       string  `json:"amount"`
	OpenAmount   string  `json:"open_amount"`
	Status       string  `json:"status"` // e.g., NEW/ACTIVE/FILLED/CANCELLED
	TimeInForce  string  `json:"time_in_force"`
	CreationTime string  `json:"created_at"`
}

// persistent on-disk state for app/trading account ids.
type persisted struct {
	AppID        string `json:"Id"`
	TradingAccID string `json:"TradingAccId"`
}

// Extraction of OCA Group Ref from posted trades
type OCAG struct {
	OCAGroupRef string `json:"oca_group_ref"`
}

// LocalityInfo alone
type LocalityInfo struct {
	Locality   string `json:"locality"`
	RelativeTo string `json:"relTo"`
}

type OrderInfo struct {
	Side       string  `json:"side"`
	Type       string  `json:"type"`
	Price      float64 `json:"price"`
	Locality   string  `json:"locality"`
	RelativeTo string  `json:"relTo"`
	Instrument string  `json:"instrument"`
}

type replaceOrderResponse struct {
	OrderIDs            []string `json:"order_ids"`
	EffectiveSide       string   `json:"effective_side"`
	EffectiveInstrument string   `json:"effective_instrument"`
	EffectivePrice      float64  `json:"effective_price"`
}

var orderDmu sync.RWMutex
var orderDetails = make(map[string]OrderInfo)

// MD is the engine instance.
type MD struct {
	opts  Options
	cli   *http.Client
	state persisted

	growQ  *safeQueue[queued]
	shrkQ  *safeQueue[queued]
	pokeCh chan struct{}

	mu   sync.RWMutex
	ctx  context.Context
	stop context.CancelFunc

	holdMu   sync.RWMutex
	Holdings map[string]OrderBook

	eventCh     chan []byte
	listenerMu  sync.Mutex
	hasListener bool
}

// ===== Safe unbounded queue (non-lossy, efficient enqueues) =====

type safeQueue[T any] struct {
	mu   sync.Mutex
	cond *sync.Cond
	data []T
}

func newQueue[T any]() *safeQueue[T] {
	q := &safeQueue[T]{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *safeQueue[T]) push(v T) {
	q.mu.Lock()
	q.data = append(q.data, v)
	q.cond.Signal()
	q.mu.Unlock()
}

// popAll returns all currently queued items (if any), non-blocking.
func (q *safeQueue[T]) popAll() (out []T) {
	q.mu.Lock()
	if len(q.data) > 0 {
		out = q.data
		q.data = nil
	}
	q.mu.Unlock()
	return
}

// ===== Construction & Initialization =====

// FromFlags constructs Options from command-line flags. Apps may also construct Options manually.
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

// New creates the MD, performs app registration (or loads cached IDs), and returns a running instance.
func New(parent context.Context, opts Options) (*MD, error) {
	if opts.AppRegistry.CalcPrice == nil {
		return nil, errors.New("AppRegistry.CalcPrice must be provided")
	}
	ctx, cancel := context.WithCancel(parent)
	ea := &MD{
		opts:     opts,
		cli:      &http.Client{Timeout: 15 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)},
		growQ:    newQueue[queued](),
		shrkQ:    newQueue[queued](),
		pokeCh:   make(chan struct{}, 1),
		ctx:      ctx,
		stop:     cancel,
		Holdings: make(map[string]OrderBook),
		eventCh:  make(chan []byte, 64),
	}
	if err := ea.ensureIDs(); err != nil {
		cancel()
		return nil, err
	}
	for {
		_, err := ea.ListInstruments(context.Background())
		if err == nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	go ea.run()
	return ea, nil
}

func (e *MD) ensureIDs() error {
	// Load from disk if present
	path := e.opts.StatePath
	if path == "MASTER" {
		s := e.state
		s.AppID = "MASTER"
		s.TradingAccID = "MASTER"
		e.state = s
		return nil
	}
	if path == "" {
		path = "./ea_state.json"
	}
	if b, err := os.ReadFile(path); err == nil {
		var s persisted
		if json.Unmarshal(b, &s) == nil && s.AppID != "" && s.TradingAccID != "" {
			e.state = s
			return nil
		}
	}
	// Otherwise register app
	url := fmt.Sprintf("http://%s/apps/create/%s", e.opts.ServerName, e.opts.AppName)
	resp, err := e.cli.Post(url, "application/json", http.NoBody)
	if err != nil {
		return fmt.Errorf("apps/create: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("apps/create bad status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var s persisted
	if err := json.NewDecoder(resp.Body).Decode(&s); err != nil {
		return fmt.Errorf("apps/create decode: %w", err)
	}
	if s.AppID == "" || s.TradingAccID == "" {
		return fmt.Errorf("apps/create missing fields: %+v", s)
	}
	e.state = s
	_ = os.MkdirAll(filepath.Dir(path), 0o755)
	_ = os.WriteFile(path, mustJSON(s), 0o644)
	return nil
}

// Stop shuts down the MD.
func (e *MD) Stop() { e.stop() }

// ===== HTTP Handlers =====

// Handler returns an http.Handler that exposes /grow and /shrink.
func (e *MD) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/grow", e.handleEnqueue(e.growQ))
	mux.HandleFunc("/shrink", e.handleEnqueue(e.shrkQ))
	mux.HandleFunc("/grow-success", e.handleGrowSuccess())
	mux.HandleFunc("/shrink-success", e.handleShrinkSuccess())
	mux.HandleFunc("/events", e.handleEvents())
	return mux
}

func (e *MD) handleEnqueue(q *safeQueue[queued]) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var payload []NodeSpec
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		now := time.Now()
		for _, n := range payload {
			q.push(queued{node: n, arrivedAt: now})
		}
		// Poke the main loop (non-blocking)
		select {
		case e.pokeCh <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusAccepted)
	}
}

type filledNodeReq struct {
	BuyerOrderID   string `json:"buyer_order_id"`
	BuyerOCAGroup  string `json:"buyer_oca_group"`
	InstrumentName string `json:"instrument_name"`
}

type soldNodeReq struct {
	SellerOrderID  string `json:"seller_order_id"`
	SellerOCAGroup string `json:"seller_oca_group"`
	InstrumentName string `json:"instrument_name"`
}

func (e *MD) handleGrowSuccess() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var got filledNodeReq
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		e.holdMu.Lock()
		if got.InstrumentName != "" {
			localInfo := orderDetails[got.BuyerOCAGroup]
			book, _ := e.fetchBook(context.Background(), got.InstrumentName, nil)
			e.Holdings[got.InstrumentName] = book
			log.Printf("[DEBUG] Added %s to holdings with %s", got.InstrumentName, localInfo.Locality)
			e.emitNewNodeEvent(got.InstrumentName, book, got.BuyerOCAGroup)
		}
		e.holdMu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}
}

func (e *MD) handleShrinkSuccess() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var got soldNodeReq
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		e.holdMu.Lock()
		if got.InstrumentName != "" {
			book, _ := e.fetchBook(context.Background(), got.InstrumentName, nil)
			delete(e.Holdings, got.InstrumentName)
			log.Printf("[DEBUG] Dropped %s from holdings", got.InstrumentName)
			e.emitRemovedNodeEvent(got.InstrumentName, book)
		}
		e.holdMu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}
}

func (e *MD) emitNewNodeEvent(instrument string, book OrderBook, ocaGroupRef string) {
	evt := map[string]any{
		"type":       "node.added",
		"time":       time.Now().UTC().Format(time.RFC3339Nano),
		"instrument": instrument,
		"locality":   orderDetails[ocaGroupRef].Locality,
		"relativeTo": orderDetails[ocaGroupRef].RelativeTo,
		"bestBid":    book.BestBid,
		"bestAsk":    book.BestAsk,
	}
	b, _ := json.Marshal(evt)
	select {
	case e.eventCh <- b:
	default:
		// drop if listener is slow; buffer is intentionally bounded
		log.Printf("[WARN] event buffer full; dropping node.added for %s", instrument)
	}
}

func (e *MD) emitRemovedNodeEvent(instrument string, book OrderBook) {
	evt := map[string]any{
		"type":       "node.removed",
		"time":       time.Now().UTC().Format(time.RFC3339Nano),
		"instrument": instrument,
		"bestBid":    book.BestBid,
		"bestAsk":    book.BestAsk,
	}
	b, _ := json.Marshal(evt)
	select {
	case e.eventCh <- b:
	default:
		log.Printf("[WARN] event buffer full; dropping node.removed for %s", instrument)
	}
}

func (e *MD) handleEvents() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		// enforce single listener
		e.listenerMu.Lock()
		if e.hasListener {
			e.listenerMu.Unlock()
			http.Error(w, "listener already registered", http.StatusConflict)
			return
		}
		e.hasListener = true
		e.listenerMu.Unlock()
		defer func() {
			e.listenerMu.Lock()
			e.hasListener = false
			e.listenerMu.Unlock()
		}()

		// SSE headers
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		// Initial ping so clients know we're alive
		io.WriteString(w, ":ok\n\n")
		flusher.Flush()

		// Stream loop
		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				return
			case <-e.ctx.Done():
				return
			case msg := <-e.eventCh:
				_, _ = w.Write([]byte("data: "))
				_, _ = w.Write(msg)
				_, _ = w.Write([]byte("\n\n"))
				flusher.Flush()
			}
		}
	}
}

// Serve starts an internal HTTP server on addr (e.g., ":8080").
func (e *MD) Serve(addr string) *http.Server {
	srv := &http.Server{Addr: addr, Handler: e.Handler()}
	go func() {
		_ = srv.ListenAndServe()
	}()
	return srv
}

// ===== Main Loop =====

func (e *MD) run() {
	ticker := time.NewTicker(e.opts.TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			// time-based kick
		case <-e.pokeCh:
			// immediate kick after enqueue
		}
		// 1) Process grows
		//e.processGrow()           MADCIM orders are managed by the market and their repartee bid
		// 2) Process shrinks
		//e.processShrink()         MADCIM orders are managed by the market and their repartee bid
		// 3) Reprice active orders
		e.repriceOpenOrders() // MADCIM only sets new prices (cancel and redeploy an order)
		// 4) Check Price Breach
		//e.checkPriceBreach()
	}
}

func (e *MD) repriceOpenOrders() {
	ctx, span := Tracer.Start(context.Background(), "reprice_open_orders")
	defer span.End()

	orders, err := e.listOrders(ctx)
	if err != nil {
		log.Printf("[ERR] In repriceOpenOrders(): %s", err)
		return
	}
	for o, _ := range orders {
		orderDmu.RLock()
		deets := orderDetails[o]
		orderDmu.RUnlock()

		octx, ospan := Tracer.Start(ctx, "reprice_order",
			trace.WithAttributes(
				attribute.String("instrument", deets.Instrument),
				attribute.String("side", deets.Side),
				attribute.String("type", deets.Type),
			),
		)

		var node NodeSpec
		if deets.Side == "BUY" && deets.Type == "LIMIT" {
			node = NodeSpec{NodeType: deets.Instrument, Locality: "", RelTo: ""}
			book, err := e.fetchBook(octx, node.NodeType, nil)
			if err != nil {
				log.Printf("[ERR] In fetchBook in repriceOpenOrders(): %s for %s", err, node.NodeType)
				ospan.End()
				continue
			}
			newPrice := e.opts.AppRegistry.CalcPrice(node, book, "GROW")
			if !math.IsNaN(newPrice) && !approxEqual(newPrice, deets.Price) {
				_ = e.replaceOrderWithBuy(octx, o, node, newPrice)
			} else {
				ospan.AddEvent("no_price_change")
			}
		}
		if deets.Side == "SELL" && deets.Type == "LIMIT" {
			node = NodeSpec{NodeType: deets.Instrument, Locality: "", RelTo: ""}
			book, err := e.fetchBook(octx, node.NodeType, nil)
			if err != nil {
				log.Printf("[ERR] In fetchBook in repriceOpenOrders(): %s for %s", err, node.NodeType)
				ospan.End()
				continue
			}
			newPrice := e.opts.AppRegistry.CalcPrice(node, book, "SHRINK")
			if !math.IsNaN(newPrice) && !approxEqual(newPrice, deets.Price) {
				_ = e.replaceOrderWithSellL(octx, o, node, newPrice)
			} else {
				ospan.AddEvent("no_price_change")
			}
		}
		ospan.End()
	}
}

func (e *MD) checkPriceBreach(ctx context.Context) {
	e.holdMu.Lock()
	for node, _ := range e.Holdings {
		newbook, _ := e.fetchBook(ctx, node, nil)
		price := e.opts.AppRegistry.CalcPrice(NodeSpec{NodeType: node, Locality: "", RelTo: ""}, newbook, "SHRINK")
		//log.Printf("[DEBUG] Considering %d (price) vs %d (newbook.BestBid) for %s", price, newbook.BestBid, node)
		if price < newbook.BestBid {
			e.shrkQ.push(queued{
				node: NodeSpec{
					NodeType: node,
					Locality: "",
					RelTo:    "",
				},
				arrivedAt: time.Now(),
			})
		}
	}
	e.holdMu.Unlock()
}

// ===== Market REST helpers =====
func (e *MD) replaceOrderWithBuy(ctx context.Context, pubID string, n NodeSpec, price float64) error {
	rctx, span := Tracer.Start(ctx, "replace_with_buy")
	defer span.End()
	//log.Printf("[DEBUG] Replacing %s with Buy for %s locality: %s, relto: %s, at price %d", pubID, n.NodeType, n.Locality, n.RelTo, price)
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"locality":    n.Locality,
			"relTo":       n.RelTo,
			"side":        "BUY",
			"type":        "LIMIT",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       price,
		},
	}
	repl, err := e.postReplaceJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID), payload)
	if err != nil {
		fmt.Printf("post to trade-orders in submit buy: %s", err)
		return err
	}
	if orderDetails == nil {
		panic("orderDetails is nil")
	}
	if len(repl.OrderIDs) == 0 {
		panic("no oids")
	}
	side := repl.EffectiveSide
	if side == "" {
		side = "BUY"
	}
	instrument := repl.EffectiveInstrument
	if instrument == "" {
		instrument = n.NodeType
	}
	effPrice := repl.EffectivePrice
	if effPrice <= 0 {
		effPrice = price
	}
	orderDmu.Lock()
	for _, oid := range repl.OrderIDs {
		orderDetails[oid] = OrderInfo{
			Side:       side,
			Type:       "LIMIT",
			Price:      effPrice,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: instrument,
		}
	}
	orderDmu.Unlock()
	return err
}

func (e *MD) replaceOrderWithSellL(ctx context.Context, pubID string, n NodeSpec, price float64) error {
	rctx, span := Tracer.Start(ctx, "replace_with_sellL")
	defer span.End()
	//log.Printf("[DEBUG] Replacing %s with Sell for %s locality: %s, relto: %s, at price %d", pubID, n.NodeType, n.Locality, n.RelTo, price)
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"locality":    n.Locality,
			"relTo":       n.RelTo,
			"side":        "SELL",
			"type":        "LIMIT",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       price,
		},
	}
	repl, err := e.postReplaceJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID), payload)
	if err != nil {
		fmt.Printf("post to trade-orders in submit buy: %s", err)
		return err
	}
	if orderDetails == nil {
		panic("orderDetails is nil")
	}
	if len(repl.OrderIDs) == 0 {
		panic("no oids")
	}
	side := repl.EffectiveSide
	if side == "" {
		side = "SELL"
	}
	instrument := repl.EffectiveInstrument
	if instrument == "" {
		instrument = n.NodeType
	}
	effPrice := repl.EffectivePrice
	if effPrice <= 0 {
		effPrice = price
	}
	orderDmu.Lock()
	for _, oid := range repl.OrderIDs {
		orderDetails[oid] = OrderInfo{
			Side:       side,
			Type:       "LIMIT",
			Price:      effPrice,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: instrument,
		}
	}
	orderDmu.Unlock()
	return err
}

func (e *MD) SubmitSellL(n NodeSpec, price float64, replace bool, pubid string) error {
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"side":        "SELL",
			"type":        "LIMIT",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       price,
		},
	}
	var err error
	var oids []string
	if replace {
		oids, err = e.postJSON(context.Background(), fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubid), payload)
	} else {
		oids, err = e.postJSON(context.Background(), fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID), payload)
	}
	if err != nil {
		fmt.Printf("post to trade-orders in submit sellL: %s", err)
		return err
	}
	if orderDetails == nil {
		panic("orderDetails is nil")
	}
	if len(oids) == 0 {
		panic("no oids")
	}
	orderDmu.Lock()
	for _, oid := range oids {
		orderDetails[oid] = OrderInfo{
			Side:       "SELL",
			Type:       "LIMIT",
			Price:      price,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: n.NodeType,
		}
	}
	orderDmu.Unlock()
	return err
}

type InstrInfo struct {
	Name string `json:"NodeName"`
	Type string `json:"Type"`
	Geo  int    `json:"Geo"`
	Row  int    `json:"Row"`
	Rack int    `json:"Rack"`
	Slot int    `json:"Slot"`
}

func (e *MD) ListInstruments(ctx context.Context) ([]InstrInfo, error) {
	url := fmt.Sprintf("http://%s/instruments", e.opts.ServerName)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := e.cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	var out []InstrInfo
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func (e *MD) listOrders(ctx context.Context) (map[string]struct{}, error) {
	url := fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := e.cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	var out map[string]struct{}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	return out, nil
}

func (e *MD) fetchBook(ctx context.Context, instrument string, linfo *LocalityInfo) (OrderBook, error) {
	_, span := Tracer.Start(ctx, "fetch_book")
	defer span.End()
	var body = make([]byte, 0)
	if linfo != nil {
		var errr error
		body, errr = json.Marshal(linfo)
		if errr != nil {
			return OrderBook{}, errr
		}
	}
	url := fmt.Sprintf("http://%s/order-books/%s", e.opts.ServerName, instrument)

	req, err := http.NewRequest("GET", url, bytes.NewBuffer(body))
	if err != nil {
		return OrderBook{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := e.cli.Do(req)
	if err != nil {
		return OrderBook{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode/100 != 2 {
		return OrderBook{}, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	type Book struct {
		Ask map[string]string `json:"ask"`
		Bid map[string]string `json:"bid"`
	}
	var ob Book
	if err := json.NewDecoder(resp.Body).Decode(&ob); err != nil {
		return OrderBook{}, err
	}
	var out OrderBook

	// find lowest ask
	if len(ob.Ask) > 0 {
		bestAsk := math.MaxFloat64
		for k := range ob.Ask {
			price, err := strconv.ParseFloat(k, 64)
			if err != nil {
				return out, fmt.Errorf("bad ask key %q: %w", k, err)
			}
			if price < bestAsk {
				bestAsk = price
			}
		}
		out.BestAsk = bestAsk
	}

	// find highest bid
	if len(ob.Bid) > 0 {
		bestBid := -math.MaxFloat64
		for k := range ob.Bid {
			price, err := strconv.ParseFloat(k, 64)
			if err != nil {
				return out, fmt.Errorf("bad bid key %q: %w", k, err)
			}
			if price > bestBid {
				bestBid = price
			}
		}
		out.BestBid = bestBid
	}

	return out, nil
}

func (e *MD) cancel(pubID string) error {
	url := fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID)
	req, _ := http.NewRequest(http.MethodDelete, url, nil)
	resp, err := e.cli.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("DELETE %s: %s", url, resp.Status)
	}
	return nil
}

func (e *MD) postJSON(ctx context.Context, url string, payload any) ([]string, error) {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.cli.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("POST %s: %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
	}
	var out []string
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}
	return out, nil
}

func (e *MD) postReplaceJSON(ctx context.Context, url string, payload any) (replaceOrderResponse, error) {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return replaceOrderResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.cli.Do(req)
	if err != nil {
		return replaceOrderResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(resp.Body)
		return replaceOrderResponse{}, fmt.Errorf("POST %s: %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return replaceOrderResponse{}, err
	}
	var out replaceOrderResponse
	if err := json.Unmarshal(body, &out); err == nil && len(out.OrderIDs) > 0 {
		return out, nil
	}
	var ids []string
	if err := json.Unmarshal(body, &ids); err != nil {
		return replaceOrderResponse{}, fmt.Errorf("decode replace response: %w", err)
	}
	return replaceOrderResponse{OrderIDs: ids}, nil
}

// ===== Helpers =====

func approxEqual(a, b float64) bool {
	const eps = 1e-9
	if a == b {
		return true
	}
	if a == 0 || b == 0 {
		return false
	}
	if diff := a - b; diff < 0 {
		diff = -diff
	}
	return (a-b < eps && b-a < eps)
}

func mustJSON(v any) []byte {
	b, _ := json.MarshalIndent(v, "", "  ")
	return b
}

package ea

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// handleSpendReq returns current spend rate.
func (e *EA) handleSpendReq() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_spend_request")
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		costPerTimeNow := e.BillingSnapshot()
		w.Header().Set("Content-Type", "application/json")

		if err := json.NewEncoder(w).Encode(costPerTimeNow); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
}

// handleEnqueue enqueues grow/shrink requests.
func (e *EA) handleEnqueue(q *safeQueue) http.HandlerFunc {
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
			log.Printf("[EA enqueue] app=%s node=%s locality=%s relto=%s", e.opts.AppName, n.NodeType, n.Locality, n.RelTo)
			q.checkNpush(queued{node: n, arrivedAt: now})
		}
		w.WriteHeader(http.StatusAccepted)
		// Poke the main loop (non-blocking)
		select {
		case e.pokeCh <- struct{}{}:
		default:
		}
	}
}

type filledNodeReq struct {
	OrderID        string `json:"order_id"`
	InstrumentName string `json:"instrument"`
}

type NodeEvent struct {
	Ts      int64  `json:"ts"`
	Event   string `json:"event"`
	Machine string `json:"machine"`
}

func logNodeEvent(event, machine string) {
	b, err := json.Marshal(NodeEvent{
		Ts:      time.Now().UnixMilli(),
		Event:   event,
		Machine: machine,
	})
	if err != nil {
		log.Printf("[ERROR] failed to marshal node event: %v", err)
		return
	}
	fmt.Println(string(b))
}

func (e *EA) handleGrowSuccess() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_grow_success")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var got filledNodeReq
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if got.InstrumentName != "" {
			e.orderMu.Lock()
			orderInfo := e.orderDetail[got.OrderID]
			delete(e.orderDetail, got.OrderID)
			e.orderMu.Unlock()
			book, _ := e.fetchBook(r.Context(), got.InstrumentName, nil)
			// Give the app a brief protected window so async node.added handling can
			// establish any simulator-side reconfiguration state before auto-shrink
			// pricing evaluates the fresh holding.
			protectedUntil := time.Now().Add(1 * time.Second)
			e.holdMu.Lock()
			e.Holdings[got.InstrumentName] = HeldNode{
				ob:           book,
				shrkInProg:   false,
				protectUntil: protectedUntil,
			}
			e.holdMu.Unlock()
			log.Printf("[DEBUG] Added %s to holdings with %s", got.InstrumentName, orderInfo.Locality)
			logNodeEvent("add", got.InstrumentName)
			e.ledger(r.Context(), "node_added", map[string]any{"instrument": got.InstrumentName, "order_id": got.OrderID, "best_bid": book.BestBid, "best_ask": book.BestAsk})
			// Note: ocaGroupRef is still "" here, matching previous behavior.
			e.emitNewNodeEvent(got.InstrumentName, book, "")
			e.logHoldingsSnapshot("grow_success")
		}
	}
}

func (e *EA) handleShrinkSuccess() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_shrink_success")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var got filledNodeReq
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		if got.InstrumentName != "" {
			book, _ := e.fetchBook(r.Context(), got.InstrumentName, nil)
			e.holdMu.Lock()
			delete(e.Holdings, got.InstrumentName)
			e.holdMu.Unlock()
			log.Printf("[DEBUG] Removed %s from holdings", got.InstrumentName)
			logNodeEvent("remove", got.InstrumentName)
			e.ledger(r.Context(), "node_removed", map[string]any{"instrument": got.InstrumentName, "order_id": got.OrderID, "best_bid": book.BestBid, "best_ask": book.BestAsk})
			// Note: ocaGroupRef is still "" here, matching previous behavior.
			e.emitRemovedNodeEvent(got.InstrumentName, book)
			e.logHoldingsSnapshot("shrink_success")
		}
	}
}

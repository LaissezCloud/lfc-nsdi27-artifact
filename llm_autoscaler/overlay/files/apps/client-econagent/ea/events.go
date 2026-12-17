package ea

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func (e *EA) emitNewNodeEvent(instrument string, book OrderBook, ocaGroupRef string) {
	e.orderMu.RLock()
	info := e.orderDetail[ocaGroupRef]
	e.orderMu.RUnlock()
	evt := map[string]any{
		"type":       "node.added",
		"time":       time.Now().UTC().Format(time.RFC3339Nano),
		"instrument": instrument,
		"locality":   info.Locality,
		"relativeTo": info.RelativeTo,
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

func (e *EA) emitRemovedNodeEvent(instrument string, book OrderBook) {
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

func (e *EA) handleEvents() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		span := trace.SpanFromContext(r.Context())
		span.SetName("handle_events")
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}

		// enforce single listener
		e.listenerMu.Lock()
		if e.hasListener {
			e.listenerMu.Unlock()
			http.Error(w, "listener already registered", http.StatusConflict)
			log.Printf("[ERROR] LISTENER ALREADY REGISTERED+++++++++++++++")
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
			log.Printf("[ERROR] STREAMING UNSUPPORTED+++++++++++++++")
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

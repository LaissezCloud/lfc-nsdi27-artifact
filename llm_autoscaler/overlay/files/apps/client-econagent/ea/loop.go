package ea

import (
	"context"
	"fmt"
	"log"
	"math"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

func orderBookLookupInfo(instrument string, linfo *LocalityInfo) *LocalityInfo {
	if linfo != nil {
		return linfo
	}
	// Generic type-level lookups (e.g. H100/A100) should use Anywhere books.
	// Exact node-name lookups (e.g. H100_0001) must keep empty locality.
	if !strings.Contains(instrument, "_") {
		return &LocalityInfo{Locality: "Anywhere"}
	}
	return nil
}

func (e *EA) run() {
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
		e.processGrow(e.ctx)
		// 2) Process shrinks
		e.processShrink(e.ctx)
		if !e.opts.ManagedPlans {
			// Legacy applications retain their autonomous repricing and price-breach behavior.
			e.repriceOpenOrders(e.ctx)
			e.updatePrices(e.ctx)
		}
	}
}

func (e *EA) processGrow(ctx context.Context) {
	items := e.growQ.popAll()
	if len(items) == 0 {
		return
	}
	log.Printf("[EA processGrow] app=%s items=%d", e.opts.AppName, len(items))
	deadline := time.Now().Add(-e.opts.ReqTimeout)
	for _, it := range items {
		tracer := Tracer
		if tracer == nil {
			tracer = trace.NewNoopTracerProvider().Tracer("ea")
		}
		rctx, span := tracer.Start(ctx, "process_grow",
			trace.WithAttributes(
				attribute.String("instrument", it.node.NodeType),
				attribute.String("locality", it.node.Locality),
				attribute.String("relTo", it.node.RelTo),
				attribute.String("arrivedAt", it.arrivedAt.Format(time.RFC3339Nano)),
			),
		)
		if it.arrivedAt.Before(deadline) {
			log.Printf("[EA processGrow] expired node=%s", it.node.NodeType)
			span.AddEvent("expired")
			span.End()
			continue
		}
		log.Printf("[EA processGrow] node=%s locality=%s relto=%s", it.node.NodeType, it.node.Locality, it.node.RelTo)
		var linfo *LocalityInfo
		if it.node.Locality != "" {
			linfo = &LocalityInfo{Locality: it.node.Locality, RelativeTo: it.node.RelTo}
		}
		book, err := e.fetchBook(rctx, it.node.NodeType, orderBookLookupInfo(it.node.NodeType, linfo))
		if err != nil {
			log.Printf("[EA processGrow] fetchBook error for %s: %v", it.node.NodeType, err)
		}
		price := e.opts.AppRegistry.CalcPrice(it.node, book, "GROW")
		decisionID := e.decision(rctx, it.node, book, "GROW", price)
		log.Printf("[EA processGrow] computed price node=%s price=%.3f bestBid=%.3f bestAsk=%.3f", it.node.NodeType, price, book.BestBid, book.BestAsk)
		err = e.submitBuy(rctx, it.node, price, decisionID)
		if err != nil {
			log.Println(err)
		}
		span.End()
	}
}

func (e *EA) processShrink(ctx context.Context) {
	items := e.shrkQ.popAll()
	if len(items) == 0 {
		return
	}
	deadline := time.Now().Add(-e.opts.ReqTimeout)
	for _, it := range items {
		tracer := Tracer
		if tracer == nil {
			tracer = trace.NewNoopTracerProvider().Tracer("ea")
		}
		rctx, span := tracer.Start(ctx, "process_shrink",
			trace.WithAttributes(
				attribute.String("instrument", it.node.NodeType),
				attribute.String("arrivedAt", it.arrivedAt.Format(time.RFC3339Nano)),
			),
		)
		if it.arrivedAt.Before(deadline) {
			span.AddEvent("expired")
			span.End()
			continue
		}
		e.holdMu.RLock()
		hn, ok := e.Holdings[it.node.NodeType]
		e.holdMu.RUnlock()
		if !ok {
			log.Printf("[EA processShrink] skipping %s: no longer in holdings", it.node.NodeType)
			span.AddEvent("not_in_holdings")
			span.End()
			continue
		}
		shrkInProg := hn.shrkInProg
		fmt.Printf("processing shrink for %s whos sip is :%v\n", it.node.NodeType, shrkInProg)
		if shrkInProg {
			span.AddEvent("shrink_in_progress")
			span.End()
			continue
		}
		e.holdMu.Lock()
		if _, ok := e.Holdings[it.node.NodeType]; ok {
			e.Holdings[it.node.NodeType] = HeldNode{
				ob:           hn.ob,
				shrkInProg:   true,
				protectUntil: hn.protectUntil,
			}
		} else {
			e.holdMu.Unlock()
			log.Printf("[EA processShrink] skipping %s: removed before mark", it.node.NodeType)
			span.AddEvent("removed_before_mark")
			span.End()
			continue
		}
		e.holdMu.Unlock()
		e.logHoldingsSnapshot("process_shrink_marked")
		err := e.submitSell(rctx, it.node)
		if err != nil {
			log.Println(err)
		}
		span.End()
	}
}

func (e *EA) repriceOpenOrders(ctx context.Context) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	ctx, span := tracer.Start(ctx, "reprice_open_orders")
	defer span.End()

	orders, err := e.listOrders(ctx)
	if err != nil {
		log.Printf("[ERR] In repriceOpenOrders(): %s", err)
		return
	}
	for o := range orders {
		e.orderMu.RLock()
		deets := e.orderDetail[o]
		e.orderMu.RUnlock()
		rctx, rspan := tracer.Start(ctx, "reprice_order",
			trace.WithAttributes(
				attribute.String("instrument", deets.Instrument),
				attribute.String("locality", deets.Locality),
				attribute.String("relative_to", deets.RelativeTo),
				attribute.String("side", deets.Side),
				attribute.String("type", deets.Type),
			),
		)
		if deets.Side == "BUY" && deets.Type == "LIMIT" {
			var node NodeSpec
			var linfo *LocalityInfo
			if deets.Locality != "" {
				node = NodeSpec{NodeType: strings.SplitN(deets.Instrument, "_", 2)[0], Locality: deets.Locality, RelTo: deets.RelativeTo}
				linfo = &LocalityInfo{Locality: deets.Locality, RelativeTo: deets.RelativeTo}
			} else {
				node = NodeSpec{NodeType: deets.Instrument, Locality: "", RelTo: ""}
				linfo = nil
			}
			book, err := e.fetchBook(rctx, node.NodeType, orderBookLookupInfo(node.NodeType, linfo))
			if err != nil {
				log.Printf("[ERR] In fetchBook in repriceOpenOrders(): %s for %s", err, node.NodeType)
				rspan.AddEvent("err_in_fetchbook")
				rspan.End()
				continue
			}
			newPrice := e.opts.AppRegistry.CalcPrice(node, book, "GROW")
			if !math.IsNaN(newPrice) && !approxEqual(newPrice, deets.Price) {
				log.Printf("[TRACE] oldPrice: %f newPrice: %f, node: %s", deets.Price, newPrice, node)
				decisionID := e.decision(rctx, node, book, "REPRICE", newPrice)
				_ = e.replaceOrderWithBuy(rctx, o, node, newPrice)
				e.ledger(rctx, "order_replaced", map[string]any{"decision_id": decisionID, "order_id": o, "instrument": node.NodeType, "price": newPrice})
			} else {
				rspan.AddEvent(fmt.Sprintf("price_approx_equal: %f", newPrice))
			}
		}
		rspan.End()
	}
}

func (e *EA) updatePrices(ctx context.Context) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	ctx, span := tracer.Start(ctx, "update_prices")
	defer span.End()

	e.holdMu.RLock()
	keys := make([]string, 0, len(e.Holdings))
	for node := range e.Holdings {
		keys = append(keys, node)
	}
	e.holdMu.RUnlock()

	for _, node := range keys {
		e.holdMu.RLock()
		hn, ok := e.Holdings[node]
		e.holdMu.RUnlock()

		rctx, rspan := tracer.Start(ctx, "update_price",
			trace.WithAttributes(
				attribute.String("instrument", node),
			),
		)

		if !ok || hn.shrkInProg {
			rspan.AddEvent("shrink_in_progress")
			rspan.End()
			continue
		}
		if time.Now().Before(hn.protectUntil) {
			rspan.AddEvent("post_grow_protected")
			rspan.End()
			continue
		}

		newbook, err := e.fetchBook(rctx, node, nil)
		if err != nil {
			log.Printf("[ERR] In fetchBook in updatePrices(): %s for %s", err, node)
			rspan.AddEvent("err_in_fetchbook")
			rspan.End()
			continue
		}
		price := e.opts.AppRegistry.CalcPrice(NodeSpec{NodeType: node, Locality: "", RelTo: ""}, newbook, "SHRINK")
		_ = e.decision(rctx, NodeSpec{NodeType: node, Locality: "", RelTo: ""}, newbook, "SHRINK", price)
		log.Printf("[DEBUG] Considering %f (price) vs %.3f (newbook.BestBid) and %.3f (newbook.BestAsk) for %s", price, newbook.BestBid, newbook.BestAsk, node)

		if price < newbook.BestBid && !approxEqual(newbook.BestBid, price) {
			e.holdMu.Lock()
			if _, ok := e.Holdings[node]; ok {
				e.Holdings[node] = HeldNode{
					ob:           newbook,
					shrkInProg:   true,
					protectUntil: hn.protectUntil,
				}
			}
			e.holdMu.Unlock()
			e.logHoldingsSnapshot("auto_shrink_marked")
			err = e.submitSell(rctx, NodeSpec{NodeType: node, Locality: "", RelTo: ""})
			if err != nil {
				log.Println(err)
			}
		} else {
			e.holdMu.Lock()
			if _, ok := e.Holdings[node]; ok {
				e.Holdings[node] = HeldNode{
					ob:           newbook,
					shrkInProg:   false,
					protectUntil: hn.protectUntil,
				}
			}
			e.holdMu.Unlock()
		}
		rspan.End()
	}
}

func (e *EA) ClearOpenOrders() {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	ctx, span := tracer.Start(context.Background(), "clear_open_orders")
	defer span.End()
	orders, err := e.listOrders(ctx)
	if err != nil {
		log.Printf("[ERR] In clearingOpenOrders(): %s", err)
		return
	}
	for o := range orders {
		e.orderMu.RLock()
		info := e.orderDetail[o]
		e.orderMu.RUnlock()
		rctx, rspan := tracer.Start(context.Background(), "clear_open_order",
			trace.WithAttributes(
				attribute.String("instrument", info.Instrument),
				attribute.Float64("old_price", info.Price),
			),
		)
		log.Printf("[TRACE] Cancelling oldPrice: %f, node: %s, pubid: %s", info.Price, info.Instrument, o)
		e.cancelOrder(rctx, o)
		rspan.End()
	}
}

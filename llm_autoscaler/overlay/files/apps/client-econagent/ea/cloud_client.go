package ea

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

func (e *EA) replaceOrderWithBuy(ctx context.Context, pubID string, n NodeSpec, price float64) error {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "replace_order_with_buy")
	defer span.End()
	log.Printf("[DEBUG] Replacing %s with Buy for %s locality: %s, relto: %s, at price %f", pubID, n.NodeType, n.Locality, n.RelTo, price)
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
	oids, err := e.postJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID), payload)
	if err != nil {
		fmt.Printf("post to trade-orders in replace with buy: %s", err)
		return err
	}
	if len(oids) == 0 {
		panic("no oids")
	}
	e.orderMu.Lock()
	for _, oid := range oids {
		e.orderDetail[oid] = OrderInfo{
			Side:       "BUY",
			Type:       "LIMIT",
			Price:      price,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: n.NodeType,
		}
	}
	e.orderMu.Unlock()
	return err
}

func (e *EA) submitBuy(ctx context.Context, n NodeSpec, price float64, decisionIDs ...string) error {
	decisionID := ""
	if len(decisionIDs) > 0 { decisionID = decisionIDs[0] }
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "submit_buy")
	defer span.End()
	log.Printf("[TRACE] Submitting Buy for %s locality: %s, relto: %s, at price %f", n.NodeType, n.Locality, n.RelTo, price)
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
	oids, err := e.postJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID), payload)
	if err != nil {
		fmt.Printf("post to trade-orders in submit buy: %s", err)
		return err
	}
	if len(oids) == 0 {
		panic("no oids")
	}
	for _, oid := range oids { e.ledger(ctx, "order_submitted", map[string]any{"decision_id": decisionID, "order_id": oid, "instrument": n.NodeType, "side":"BUY", "price":price, "locality":n.Locality, "rel_to":n.RelTo}) }
	e.orderMu.Lock()
	for _, oid := range oids {
		e.orderDetail[oid] = OrderInfo{
			Side:       "BUY",
			Type:       "LIMIT",
			Price:      price,
			Locality:   n.Locality,
			RelativeTo: n.RelTo,
			Instrument: n.NodeType,
		}
	}
	e.orderMu.Unlock()
	return err
}

func (e *EA) submitSell(ctx context.Context, n NodeSpec) error {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "submit_sell")
	defer span.End()
	log.Printf("[DEBUG] Submitting MARKET SELL for %s", n.NodeType)
	payload := []map[string]any{
		{
			"instrument":  n.NodeType,
			"side":        "SELL",
			"type":        "MARKET",
			"timeinforce": "GTC",
			"amount":      1,
			"price":       0,
		},
	}
	_, err := e.postJSON(rctx, fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID), payload)
	return err
}

func (e *EA) listOrders(ctx context.Context) (map[string]struct{}, error) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "list_orders")
	defer span.End()
	url := fmt.Sprintf("http://%s/trade-orders/%s", e.opts.ServerName, e.state.TradingAccID)
	req, err := http.NewRequestWithContext(rctx, http.MethodGet, url, nil)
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

func (e *EA) fetchBook(ctx context.Context, instrument string, linfo *LocalityInfo) (OrderBook, error) {
	tracer := Tracer
	if tracer == nil {
		tracer = trace.NewNoopTracerProvider().Tracer("ea")
	}
	rctx, span := tracer.Start(ctx, "fetch_book")
	defer span.End()
	reqPayload := LocalityInfo{CallerAppId: e.opts.AppName}
	if linfo != nil {
		reqPayload.Locality = linfo.Locality
		reqPayload.RelativeTo = linfo.RelativeTo
		if linfo.CallerAppId != "" {
			reqPayload.CallerAppId = linfo.CallerAppId
		}
	}
	body, err := json.Marshal(reqPayload)
	if err != nil {
		return OrderBook{}, err
	}
	url := fmt.Sprintf("http://%s/order-books/%s", e.opts.ServerName, instrument)

	req, err := http.NewRequestWithContext(rctx, http.MethodGet, url, bytes.NewBuffer(body))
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

func (e *EA) cancelOrder(ctx context.Context, pubID string) error {
	url := fmt.Sprintf("http://%s/trade-orders/%s/id/%s", e.opts.ServerName, e.state.TradingAccID, pubID)
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, url, nil)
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

func (e *EA) postJSON(ctx context.Context, url string, payload any) ([]string, error) {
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
		return nil, fmt.Errorf("url: %s payload: %s got: %s, post decode: %w", url, payload, resp.Body, err)
	}
	return out, nil
}

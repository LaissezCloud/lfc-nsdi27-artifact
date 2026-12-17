package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"

	"github.com/google/uuid"
	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
	"go.opentelemetry.io/otel/trace"
)

// OrderService places, lists, reprices and cancels the orders of a trading
// account by handing them to the matching goroutine.
type OrderService struct {
	q shr.Enqueuer
}

type ReplaceTradeResponse struct {
	OrderIDs            []string `json:"order_ids"`
	EffectiveSide       Side     `json:"effective_side"`
	EffectiveInstrument string   `json:"effective_instrument"`
	EffectivePrice      float64  `json:"effective_price"`
}

// canonicalizeMasterReplaceRequest rewrites a MASTER replace request so the
// scheduler remains the source of truth for which exact-node order is being
// repriced and on which side that order currently lives.
func canonicalizeMasterReplaceRequest(oid string, req Order) (Order, error) {
	rinfo, ok := shr.LookupRoot(oid)
	if !ok {
		return req, errors.New("Could not find MASTER order in root book: " + oid)
	}
	if rinfo.ROB == nil || rinfo.ROB.Name == "" {
		return req, errors.New("Could not resolve MASTER root book for: " + oid)
	}

	switch rinfo.Side {
	case mtg.Sell:
		req.Side = SELL
	case mtg.Buy:
		req.Side = BUY
	default:
		return req, errors.New("Unknown MASTER order side for: " + oid)
	}

	// MASTER replaces are always repricing the scheduler's authoritative exact-node
	// root order. Ignore stale client locality/type metadata that could otherwise
	// redirect the replace onto the wrong book or side.
	req.Instrument = rinfo.ROB.Name
	req.Locality = ""
	req.RelTo = ""
	req.Type = LIMIT
	req.TimeInForce = GTC
	if req.Amount <= 0 {
		req.Amount = 1
	}

	return req, nil
}

// NewOrderService returns the order service; q feeds the matching goroutine.
func NewOrderService(q shr.Enqueuer) *OrderService {
	return &OrderService{q}
}

// ListOrders returns the ids of the open orders of an account.
func (s *OrderService) ListOrders(ctx context.Context, accountID string) (Result, error) {
	span := trace.SpanFromContext(ctx)
	span.SetName("get_trade_orders")
	shr.Climu.RLock()
	ta, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}

	// Copy under the lock: the response is encoded after this returns, while
	// the matching goroutine may add an order to the live map.
	ta.Ordermu.RLock()
	orders := make(map[string]struct{}, len(ta.Orders))
	for id := range ta.Orders {
		orders[id] = struct{}{}
	}
	ta.Ordermu.RUnlock()
	return reply(http.StatusOK, orders), nil
}

func (s *OrderService) buildOrder(accountID string, orderID string, req Order) (*mtg.Order, *mtg.OrderBook, Result, error) {
	var ob *mtg.OrderBook

	if req.Locality != "" && req.Side == SELL {
		return nil, nil, reply(http.StatusBadRequest, nil), errors.New("Can only sell exact nodes Expected: (Locality='') Got: (Locality='" + string(req.Locality) + "'")
	}

	// --------------------------
	// Find Correct Order Book
	// --------------------------

	type BookMap struct {
		Name string
		Map  *map[string]*mtg.OrderBook
	}
	var bookIdx string
	var bookMap BookMap
	var relN shr.Node
	var ok bool
	if req.Locality != ANYWHERE && req.Locality != "" {
		relN, ok = shr.LookupNode(req.RelTo)
		if !ok {
			return nil, nil, reply(http.StatusBadRequest, nil), errors.New("Could not find RelNode " + req.RelTo)
		}
	}
	switch req.Locality {
	case ANYWHERE:
		bookIdx = req.Instrument
		bookMap = BookMap{"ObByType", &shr.ObByType}
	case SCALE_OUT:
		bookIdx = req.Instrument +
			"|so=" + strconv.Itoa(relN.ScaleOut)
		bookMap = BookMap{"ObByTypeSO", &shr.ObByTypeSO}
	case SCALE_UP:
		bookIdx = req.Instrument +
			"|so=" + strconv.Itoa(relN.ScaleOut) +
			"|su=" + strconv.Itoa(relN.ScaleUp)
		bookMap = BookMap{"ObByTypeSOSU", &shr.ObByTypeSOSU}
	case SAME_SOCKET:
		bookIdx = req.Instrument +
			"|so=" + strconv.Itoa(relN.ScaleOut) +
			"|su=" + strconv.Itoa(relN.ScaleUp) +
			"|sock=" + strconv.Itoa(relN.Socket)
		bookMap = BookMap{"ObByTypeSOSUSock", &shr.ObByTypeSOSUSock}
	case SAME_NUMA:
		bookIdx = req.Instrument +
			"|so=" + strconv.Itoa(relN.ScaleOut) +
			"|su=" + strconv.Itoa(relN.ScaleUp) +
			"|sock=" + strconv.Itoa(relN.Socket) +
			"|numa=" + strconv.Itoa(relN.NUMA)
		bookMap = BookMap{"ObByTypeSOSUSockNUMA", &shr.ObByTypeSOSUSockNUMA}
	case "":
		bookIdx = req.Instrument
		bookMap = BookMap{"ObByName", &shr.ObByName}
	default:
		return nil, nil, reply(http.StatusBadRequest, nil), errors.New("Unknown Locality: " + string(req.Locality))
	} // switch req.Locality

	ob, ok = (*bookMap.Map)[bookIdx]
	if !ok {
		return nil, nil, reply(http.StatusBadRequest, nil), errors.New("Could not find " + bookMap.Name + ": " + bookIdx)
	}

	req, err := clampBuyLimitRequest(req, ob, orderID)
	if err != nil {
		return nil, nil, reply(http.StatusInternalServerError, nil), err
	}

	// --------------------------
	// Prepare Order for Queueing
	// --------------------------

	var oside mtg.Side
	if req.Side == SELL {
		oside = mtg.Sell
	} else {
		oside = mtg.Buy
	}

	var order *mtg.Order
	if req.Type == LIMIT {
		order = mtg.NewLimitOrder(
			orderID,                   // orderID
			oside,                     // side
			mtg.FromFloat(req.Amount), // quantity
			mtg.FromFloat(req.Price),  // price
			mtg.GTC,                   // tif
			"",                        // oco
		)
	} else if req.Type == MARKET {
		order = mtg.NewMarketOrder(
			orderID,                   // orderID
			oside,                     // side
			mtg.FromFloat(req.Amount), // quantity (in amount)
		)
	}

	return order, ob, reply(http.StatusOK, nil), nil

}

// PlaceOrders submits each order and returns the new order ids in order.
func (s *OrderService) PlaceOrders(ctx context.Context, accountID string, ctrs []Order) (Result, error) {
	span := trace.SpanFromContext(ctx)
	span.SetName("create_trade")
	shr.Climu.RLock()
	_, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}

	orderIDs := make([]string, 0, len(ctrs))

	for _, req := range ctrs {
		orderID := uuid.New().String()

		order, ob, resp, err := s.buildOrder(accountID, orderID, req)
		if err != nil {
			return resp, err
		}

		// Submit Order for Queueing
		ack := make(chan error, 1)
		if s.q.Enqueue(shr.Job{CTX: ctx, ReqType: shr.NEWORDER, OrderID: orderID, TradingAccID: accountID, Book: ob, Body: order, Ack: ack}) {
			if ack != nil {
				if err = <-ack; err != nil {
					return reply(http.StatusInternalServerError, nil), errors.New("Matching Engine Failed: " + err.Error())
				}
				orderIDs = append(orderIDs, orderID) // processed
			} else {
				orderIDs = append(orderIDs, orderID+"-enq") // enqueued
			}
		} else {
			return reply(http.StatusServiceUnavailable, nil), errors.New("Queue Full.")
		}
	} // for _, req := range createTradeRequests

	return reply(http.StatusOK, orderIDs), nil
}

// FindOrder answers whether an order of the account is still open.
func (s *OrderService) FindOrder(ctx context.Context, accountID string, oid string) (Result, error) {
	span := trace.SpanFromContext(ctx)
	span.SetName("get_trade_order_by_id")
	shr.Climu.RLock()
	ta, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}

	ta.Ordermu.RLock()
	for orderid, order := range ta.Orders {
		if orderid == oid {
			ta.Ordermu.RUnlock()
			return reply(http.StatusOK, order), nil
		}
	}
	ta.Ordermu.RUnlock()

	return reply(http.StatusNotFound, nil), errors.New("Trade Order id:" + accountID + "doesn't (or no longer) exists")
}

// ReplaceOrder reprices an open order in place (same id).
func (s *OrderService) ReplaceOrder(ctx context.Context, accountID string, oid string, ctrs []Order) (Result, error) {
	span := trace.SpanFromContext(ctx)
	span.SetName("replace_trade_of_id")
	shr.Climu.RLock()
	_, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}

	orderIDs := make([]string, 0, len(ctrs))

	// The text below is part of the wire format (clients log it); keep it.
	if len(ctrs) > 1 {
		return reply(http.StatusNotImplemented, nil), errors.New("ReplaceTradeOfId for multiple trades is not yet implemented")
	}

	var reqtype shr.JobReq
	if accountID == "MASTER" {
		reqtype = shr.MREPLACE
	} else {
		reqtype = shr.REPLACE
	}

	var effectiveSide Side
	var effectiveInstrument string
	var effectivePrice float64

	for _, req := range ctrs {
		if accountID == "MASTER" {
			var err error
			req, err = canonicalizeMasterReplaceRequest(oid, req)
			if err != nil {
				return reply(http.StatusBadRequest, nil), err
			}
		}

		effectiveSide = req.Side
		effectiveInstrument = req.Instrument
		effectivePrice = req.Price
		order, ob, resp, err := s.buildOrder(accountID, oid, req)
		if err != nil {
			return resp, err
		}

		// Submit Order for Queueing
		ack := make(chan error, 1)
		if s.q.Enqueue(shr.Job{CTX: ctx, ReqType: reqtype, OrderID: oid, TradingAccID: accountID, Book: ob, Body: order, Ack: ack}) {
			if ack != nil {
				if err = <-ack; err != nil {
					return reply(http.StatusInternalServerError, nil), errors.New("Matching Engine Failed: " + err.Error())
				}
				if accountID == "MASTER" {
					postPrice := effectivePrice
					if post, ok := shr.LookupRoot(oid); ok {
						if post.ROB != nil {
							effectiveInstrument = post.ROB.Name
							switch post.Side {
							case mtg.Sell:
								effectiveSide = SELL
								if bestAsk := post.ROB.GetBestAsk(); bestAsk > 0 {
									postPrice = bestAsk
								}
							case mtg.Buy:
								effectiveSide = BUY
								if bestBid := post.ROB.GetBestBid(); bestBid > 0 {
									postPrice = bestBid
								}
							}
						}
					}
					effectivePrice = postPrice
				}
				orderIDs = append(orderIDs, oid) // processed
			} else {
				orderIDs = append(orderIDs, oid+"-enq") // enqueued
			}
		} else {
			return reply(http.StatusServiceUnavailable, nil), errors.New("Queue Full.")
		}
	} // for _, req := range createTradeRequests

	if accountID == "MASTER" {
		return reply(http.StatusOK, ReplaceTradeResponse{
			OrderIDs:            orderIDs,
			EffectiveSide:       effectiveSide,
			EffectiveInstrument: effectiveInstrument,
			EffectivePrice:      effectivePrice,
		}), nil
	}
	return reply(http.StatusOK, orderIDs), nil
}

// CancelOrder withdraws an open order.
func (s *OrderService) CancelOrder(ctx context.Context, accountID string, oid string) (Result, error) {
	span := trace.SpanFromContext(ctx)
	span.SetName("delete_trade_order")
	shr.Climu.RLock()
	_, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}

	ack := make(chan error, 1)
	if s.q.Enqueue(shr.Job{CTX: ctx, ReqType: shr.CANCEL, TradingAccID: accountID, OrderID: oid, Ack: ack}) {
		if ack != nil {
			if err := <-ack; err != nil {
				return reply(http.StatusInternalServerError, nil), errors.New("Matching Engine Failed: " + err.Error())
			}
			return reply(http.StatusOK, nil), nil
		} else {
			return reply(http.StatusAccepted, nil), nil
		}
	} else {
		return reply(http.StatusServiceUnavailable, nil), errors.New("Queue Full.")
	}
}

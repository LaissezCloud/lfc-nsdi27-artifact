package api

import (
	"context"
	"errors"
	"net/http"

	"github.com/google/uuid"
	fcfs "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/fcfs"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
	"go.opentelemetry.io/otel/trace"
)

// OrderService places, lists, reprices and cancels the orders of a trading
// account by handing them to the matching goroutine.
type OrderService struct {
	q shr.Enqueuer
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

// RefusedOrderID is returned in place of an order id when the market refuses a
// BUY (limit below the posted price). The EA turns it into a grow.rejected
// event for the tenant.
const RefusedOrderID = "REFUSED"

func callerAppID(accountID string) string {
	shr.Climu.RLock()
	defer shr.Climu.RUnlock()
	if ta, ok := shr.Clients[accountID]; ok {
		return ta.AppId
	}
	return ""
}

func (s *OrderService) buildOrder(accountID string, orderID string, req Order) (string, string, map[string][]*shr.Claim, Result, error) {
	if req.Locality != "" && req.Side == SELL {
		return "VOID", "", nil, reply(http.StatusBadRequest, nil), errors.New("Can only sell exact nodes Expected: (Locality='') Got: (Locality='" + string(req.Locality) + "'")
	}

	// --------------------------
	// Find Correct Order Book
	// --------------------------

	type BookMap struct {
		Name string
		Map  map[string][]*shr.Claim
	}
	type BookMapP struct {
		Name string
		Map  map[string][]*shr.Node
	}
	var bookIdx string
	var bookMap BookMap
	var bookMapP BookMapP
	var relN *shr.Node
	var ok bool
	if req.Locality != ANYWHERE && req.Locality != "" {
		relN, ok = shr.NodeMap[req.RelTo]
		if !ok {
			return "VOID", "", nil, reply(http.StatusBadRequest, nil), errors.New("Could not find RelNode " + req.RelTo)
		}
	}
	switch req.Locality {
	case ANYWHERE:
		bookIdx = req.Instrument
		bookMap = BookMap{"ObByType", fcfs.Sched.QType}
		bookMapP = BookMapP{"ObByType", fcfs.Sched.Cluster.ByType}
	case SCALE_OUT:
		bookIdx = shr.MakeSOKey(relN)
		bookMap = BookMap{"ObByTypeSO", fcfs.Sched.QTypeSO}
		bookMapP = BookMapP{"ObByTypeSO", fcfs.Sched.Cluster.ByTypeSO}
	case SCALE_UP:
		bookIdx = shr.MakeSOSUKey(relN)
		bookMap = BookMap{"ObByTypeSOSU", fcfs.Sched.QTypeSOSU}
		bookMapP = BookMapP{"ObByTypeSOSU", fcfs.Sched.Cluster.ByTypeSOSU}
	case SAME_SOCKET:
		bookIdx = shr.MakeSOSUSockKey(relN)
		bookMap = BookMap{"ObByTypeSOSUSock", fcfs.Sched.QTypeSOSUSock}
		bookMapP = BookMapP{"ObByTypeSOSUSock", fcfs.Sched.Cluster.ByTypeSOSUSock}
	case SAME_NUMA:
		bookIdx = shr.MakeSOSUSockNUMAKey(relN)
		bookMap = BookMap{"ObByTypeSOSUSockNUMA", fcfs.Sched.QTypeSOSUSockNUMA}
		bookMapP = BookMapP{"ObByTypeSOSUSockNUMA", fcfs.Sched.Cluster.ByTypeSOSUSockNUMA}
	case "":
		return orderID, req.Instrument, fcfs.Sched.QName, reply(http.StatusOK, nil), nil
	default:
		return "VOID", "", nil, reply(http.StatusBadRequest, nil), errors.New("Unknown Locality: " + string(req.Locality))
	} // switch req.Locality

	//_, ok = bookMap.Map[bookIdx]
	//if !ok { return "VOID", "", nil, reply(http.StatusBadRequest, nil), errors.New("Could not find " + bookMap.Name + ": " + bookIdx) }

	pricer, _ := bookMapP.Map[bookIdx]
	if len(pricer) == 0 {
		return "VOID", "", nil, reply(http.StatusBadRequest, nil), errors.New("Could not find " + bookMap.Name + ": " + bookIdx)
	}
	// Admission at the price the caller is billed (list, or the spot price for a
	// preemptible tenant under FCFS-P). A limit below it is refused and the
	// tenant is told (order id RefusedOrderID); nothing is remembered.
	if req.Side == BUY && !fcfs.Sched.Admits(callerAppID(accountID), pricer[0].Price, req.Price) {
		return RefusedOrderID, "", nil, reply(http.StatusOK, []string{RefusedOrderID}), nil
	}

	return orderID, bookIdx, bookMap.Map, reply(http.StatusOK, nil), nil

}

// PlaceOrders submits each order and returns the new order ids in order.
func (s *OrderService) PlaceOrders(ctx context.Context, accountID string, ctrs []Order) (Result, error) {
	span := trace.SpanFromContext(ctx)
	span.SetName("create_trade")
	shr.Climu.RLock()
	ta, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}

	orderIDs := make([]string, 0, len(ctrs))

	for _, req := range ctrs {
		orderID, ob_key, ob_map, resp, err := s.buildOrder(accountID, uuid.New().String(), req)
		if err != nil {
			return resp, err
		}
		if orderID == RefusedOrderID {
			orderIDs = append(orderIDs, RefusedOrderID)
			continue
		}
		c := &shr.Claim{
			AppID:     ta.AppId,
			TAID:      accountID,
			ReqID:     orderID,
			Type:      req.Instrument,
			Locality:  shr.LocalityType(req.Locality),
			RelTo:     req.RelTo,
			Amount:    uint32(req.Amount),
			Remaining: uint32(req.Amount),
			Price:     req.Price,
		}

		var reqtype shr.JobReq
		if req.Side == SELL {
			reqtype = shr.NEWSELL
		} else {
			reqtype = shr.NEWBUY
		}

		// Submit Order for Queueing
		ack := make(chan error, 1)
		if s.q.Enqueue(shr.Job{CTX: ctx, ReqType: reqtype, OrderID: orderID, Price: req.Price, OrderBookKey: ob_key, OrderBookMap: ob_map, OrderClaim: c, TradingAccID: accountID, Ack: ack}) {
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
// NOTE: This is predominantely used for repricing and therefore is Disabled for FCFS
func (s *OrderService) ReplaceOrder(ctx context.Context, accountID string, oid string, ctrs []Order) (Result, error) {
	// FCFS has no repricing: the price that matters is checked at admission and
	// the holder pays the posted price. A replace only updates the limit shown
	// on the bid side of the book; a new limit below the posted price
	// withdraws the waiting request and is reported as refused.
	shr.Climu.RLock()
	_, ok := shr.Clients[accountID]
	shr.Climu.RUnlock()
	if !ok {
		return reply(http.StatusNotFound, nil), errors.New("Could not find a trading account with id: " + accountID)
	}
	if len(ctrs) != 1 || ctrs[0].Side != BUY {
		return reply(http.StatusOK, []string{oid}), nil
	}
	ack := make(chan error, 1)
	if !s.q.Enqueue(shr.Job{CTX: ctx, ReqType: shr.REPLACE, OrderID: oid, Price: ctrs[0].Price, TradingAccID: accountID, Ack: ack}) {
		return reply(http.StatusServiceUnavailable, nil), errors.New("Queue Full.")
	}
	if err := <-ack; err != nil {
		if errors.Is(err, shr.ErrRefused) {
			return reply(http.StatusOK, []string{RefusedOrderID}), nil
		}
		return reply(http.StatusInternalServerError, nil), errors.New("Matching Engine Failed: " + err.Error())
	}
	return reply(http.StatusOK, []string{oid}), nil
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

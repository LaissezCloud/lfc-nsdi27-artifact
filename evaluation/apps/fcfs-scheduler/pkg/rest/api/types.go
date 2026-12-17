package api

// Request bodies of the market API (api/market-api.yaml, schemas Order and
// BookQuery). encoding/json names these Go types in the 400 answer
// to a body of the wrong shape (e.g. "Go struct field Order.amount of type
// float64"); no client reads that text.

// LocalityType is the placement scope of a bid: how close the node it buys
// must be to the node named in relTo. Empty means "this exact node".
type LocalityType string

const (
	ANYWHERE    LocalityType = "Anywhere"   // any node of the type
	SCALE_OUT   LocalityType = "ScaleOut"   // same scale-out domain as relTo
	SCALE_UP    LocalityType = "ScaleUp"    // same scale-up domain as relTo
	SAME_SOCKET LocalityType = "SameSocket" // same socket as relTo
	SAME_NUMA   LocalityType = "SameNUMA"   // same NUMA node as relTo
)

// Side says whether an order buys or sells a node.
type Side string

const (
	SELL Side = "SELL"
	BUY  Side = "BUY"
)

// OrderType is LIMIT (rest at a price) or MARKET (take the best price).
type OrderType string

const (
	LIMIT  OrderType = "LIMIT"
	MARKET OrderType = "MARKET"
)

// TimeInForce is sent by every client (GTC); the market keeps every
// order until it fills or is cancelled, whatever the value.
type TimeInForce string

const (
	GTC TimeInForce = "GTC" // good till cancelled
	IOC TimeInForce = "IOC" // immediate or cancel (not honoured)
)

// Order is one order of a POST /trade-orders/... body
// (the body is a JSON list of these).
type Order struct {
	Instrument  string       `json:"instrument"` // node type, or node name when Locality is ""
	Locality    LocalityType `json:"locality,omitempty"`
	RelTo       string       `json:"relTo,omitempty"` // reference node of a scoped bid
	Side        Side         `json:"side"`
	Type        OrderType    `json:"type"`
	TimeInForce TimeInForce  `json:"timeInForce"`
	Amount      float64      `json:"amount"`
	Price       float64      `json:"price,omitempty"`
}

// firstMissing names the first field the market needs that the order leaves
// empty (or zero), or returns "" when all are given.
func (o Order) firstMissing() string {
	switch {
	case o.Instrument == "":
		return "instrument"
	case o.Side == "":
		return "side"
	case o.Type == "":
		return "type"
	case o.TimeInForce == "":
		return "timeInForce"
	case o.Amount == 0:
		return "amount"
	}
	return ""
}

// GetOrderBookRequest is the optional JSON body of GET /order-books/{name}:
// which scope of the book to show, and to whom (the FCFS market prices per
// caller).
type GetOrderBookRequest struct {
	Locality    LocalityType `json:"locality,omitempty"`
	RelTo       string       `json:"relTo,omitempty"`
	CallerAppId string       `json:"callerAppId,omitempty"`
}

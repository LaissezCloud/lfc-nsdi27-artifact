package ea

// Options configures an EA instance.
import "time"

type Options struct {
	ServerName   string        // base host:port (e.g., market:4000 without scheme)
	ReqTimeout   time.Duration // timeout for processing queued grow/shrink items
	AppName      string        // docker container name (app name)
	TickInterval time.Duration // how often to kick the main loop
	StatePath    string        // path for persistent state (default ./ea_state.json)
	AppRegistry  Registry      // app-supplied function set
	RunID        string
	DashboardURL string
	// ManagedPlans disables autonomous repricing and price-breach sells. A
	// validated external MarketPlan becomes the sole source of market changes.
	ManagedPlans bool
}

// Registry holds app-specific callbacks.
// CalcPrice has access to NodeSpec and OrderBook and returns a BUY limit price.
type Registry struct {
	CalcPrice    func(node NodeSpec, book OrderBook, growShrink string) float64
	ExplainPrice func(node NodeSpec, book OrderBook, growShrink string, price float64) PriceDecision
}

type PriceDecision struct {
	PolicyID      string             `json:"policy_id,omitempty"`
	PolicyVersion string             `json:"policy_version,omitempty"`
	Action        string             `json:"action"`
	Node          NodeSpec           `json:"node"`
	MarketInputs  OrderBook          `json:"market_inputs"`
	Inputs        map[string]any     `json:"inputs,omitempty"`
	Components    map[string]float64 `json:"components,omitempty"`
	Price         float64            `json:"price"`
	Rationale     []string           `json:"rationale,omitempty"`
}

// NodeSpec describes a desired node to grow/shrink.
type NodeSpec struct {
	NodeType string         `json:"NodeType"`
	Locality string         `json:"locality"`
	RelTo    string         `json:"relTo"`
	Meta     map[string]any `json:"meta"`
}

// OrderBook mirrors the market response for an instrument.
type OrderBook struct {
	BestBid float64 `json:"BestBidPrice"`
	BestAsk float64 `json:"BestAskPrice"`
}

type HeldNode struct {
	ob           OrderBook
	shrkInProg   bool
	protectUntil time.Time
}

// persistent on-disk state for app/trading account ids.
type persisted struct {
	TradingAccID string `json:"string"`
}

// LocalityInfo alone
type LocalityInfo struct {
	Locality    string `json:"locality"`
	RelativeTo  string `json:"relTo"`
	CallerAppId string `json:"callerAppId,omitempty"`
}

type OrderInfo struct {
	Side       string  `json:"side"`
	Type       string  `json:"type"`
	Price      float64 `json:"price"`
	Locality   string  `json:"locality"`
	RelativeTo string  `json:"relTo"`
	Instrument string  `json:"instrument"`
}

// MarketState is a read-only copy suitable for a frozen policy snapshot.
type MarketState struct {
	Holdings []HoldingSnapshot `json:"holdings"`
	Orders   []OrderSnapshot   `json:"orders"`
}

type HoldingSnapshot struct {
	NodeID           string    `json:"node_id"`
	Book             OrderBook `json:"book"`
	ShrinkInProgress bool      `json:"shrink_in_progress"`
	ProtectedUntil   time.Time `json:"protected_until"`
}

type OrderSnapshot struct {
	ID   string    `json:"id"`
	Info OrderInfo `json:"info"`
}

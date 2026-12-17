package shared

import (
    "errors"
    "fmt"
    "sync"
    "context"
    "strconv"
) 

type JobReq string

const (
    NEWBUY    JobReq = "NEWBUY"
    NEWSELL   JobReq = "NEWSELL"
    CANCEL    JobReq = "CANCEL"
    REPLACE   JobReq = "REPLACE"
    MREPLACE  JobReq = "MREPLACE"
    TIER      JobReq = "TIER" // a tenant chooses its tier (fcfs-spot; fcfs/tiers.go)
)

type LocalityType string

const (
	ANYWHERE    LocalityType = "Anywhere"
	SCALE_OUT   LocalityType = "ScaleOut"
	SCALE_UP    LocalityType = "ScaleUp"
	SAME_SOCKET LocalityType = "SameSocket"
	SAME_NUMA   LocalityType = "SameNUMA"
)

type Claim struct {
    AppID       string
    TAID        string
    ReqID       string
    Type        string
    Locality    LocalityType
    RelTo       string      // name of reference node, for non-ANYWHERE
    Seq         uint64      // filled by scheduler
    Price       float64     // the tenant's limit price (for the order book's bid side)

    Amount    uint32 // requested total units
    Remaining uint32 // how many still needed
}

type Job struct {
    CTX context.Context
    ReqType JobReq
    OrderID string
    Price float64 // limit price captured from the submitted trade request
    OrderBookKey string
    OrderBookMap map[string][]*Claim
    OrderClaim *Claim
    TradingAccID string
    Tier string // TIER jobs: the tier the tenant chose
    Ack  chan error 
}

// ErrRefused marks a job the market refused (limit below the posted price).
var ErrRefused = errors.New("refused: limit below posted price")

type Enqueuer interface{ Enqueue(b Job) bool }

type ChanEnq struct{ ch chan<- Job }
func NewEnqueuer(ch chan<- Job) *ChanEnq { return &ChanEnq{ch} }
func (e *ChanEnq) Enqueue(b Job) bool {
	select { case e.ch <- b: return true; default: return false }
}

type TradingAccount struct {
    AppId  string
    Orders map[string]struct{}    
    Ordermu sync.RWMutex
}

var Climu sync.RWMutex
var Clients = make(map[string]*TradingAccount)

// -----------------------------------------------------------------
//                        CLUSTER HARDWARE
// -----------------------------------------------------------------
type Node struct {
	Name     string  `json:"name"`
	Type     string  `json:"type"`
    Geo      int     `json:"geo"`
    Row      int     `json:"row"`
    Rack     int     `json:"rack"`
    Slot     int     `json:"slot"`
	ScaleOut int     `json:"scale_out"`
	ScaleUp  int     `json:"scale_up"`
	Socket   int     `json:"socket"`
	NUMA     int     `json:"numa"`
	Price    float64 `json:"price"`
}

func (n Node) ToString() string {
    return fmt.Sprintf("%s|%s|so=%d|su=%d|sock=%d|numa=%d|price=%.2f",
        n.Name, n.Type, n.ScaleOut, n.ScaleUp, n.Socket, n.NUMA, n.Price)
}

var NodeMap map[string]*Node

type Cluster struct {
    Nodes     []*Node

    ByName    map[string]*Node
    ByType    map[string][]*Node
    ByTypeSO  map[string][]*Node
    ByTypeSOSU  map[string][]*Node
    ByTypeSOSUSock  map[string][]*Node
    ByTypeSOSUSockNUMA  map[string][]*Node
}

// -----------------------------------------------------------------
//                        Helpers
// -----------------------------------------------------------------

func MakeSOKey( n *Node) string { 
    return n.Type+"|so="+strconv.Itoa(n.ScaleOut)
}
func MakeSOSUKey( n *Node) string { 
    return n.Type+"|so="+strconv.Itoa(n.ScaleOut)+
                  "|su="+strconv.Itoa(n.ScaleUp)
}
func MakeSOSUSockKey( n *Node) string { 
    return n.Type+ "|so="+strconv.Itoa(n.ScaleOut)+
                   "|su="+strconv.Itoa(n.ScaleUp)+
                   "|sock="+strconv.Itoa(n.Socket)
}
func MakeSOSUSockNUMAKey( n *Node) string { 
    return n.Type+ "|so="+strconv.Itoa(n.ScaleOut)+
                   "|su="+strconv.Itoa(n.ScaleUp)+
                   "|sock="+strconv.Itoa(n.Socket)+
                   "|numa="+strconv.Itoa(n.NUMA)
}

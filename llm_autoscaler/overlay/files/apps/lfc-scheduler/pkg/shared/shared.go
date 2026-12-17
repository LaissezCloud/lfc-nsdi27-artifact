package shared

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
)

type JobReq string

const (
	NEWORDER JobReq = "NEWORDER"
	CANCEL   JobReq = "CANCEL"
	REPLACE  JobReq = "REPLACE"
	MREPLACE JobReq = "MREPLACE"
)

type Job struct {
	CTX          context.Context
	ReqType      JobReq
	OrderID      string
	TradingAccID string
	Book         *matchingo.OrderBook
	Body         *matchingo.Order
	Ack          chan error
}

type Enqueuer interface{ Enqueue(b Job) bool }

type ChanEnq struct{ ch chan<- Job }

func NewEnqueuer(ch chan<- Job) *ChanEnq { return &ChanEnq{ch} }
func (e *ChanEnq) Enqueue(b Job) bool {
	select {
	case e.ch <- b:
		return true
	default:
		return false
	}
}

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
	Busy     bool
}

func PrintUtilization() {
	utilPrint := struct {
		TS     int64              `json:"ts"`
		Util   map[string]float64 `json:"util"`
		Bmap   string             `json:"bmap"`
		Prices map[string]float64 `json:"prices"`
	}{
		TS:     time.Now().Unix(),
		Util:   make(map[string]float64),
		Prices: make(map[string]float64),
	}

	typeCnt := make(map[string]float64)
	bits := make([]byte, 0, len(Nordered))
	for _, n := range Nordered {
		node, _ := LookupNode(n.Name)
		if ob := ObByName[n.Name]; ob != nil {
			price := ob.GetBestBid()
			bestAsk := ob.GetBestAsk()
			if bestAsk > 0.0 && (price <= 0.0 || price < bestAsk) {
				price = bestAsk
			}
			utilPrint.Prices[n.Name] = price
		} else {
			utilPrint.Prices[n.Name] = 0.0
		}
		typeCnt[node.Type] = typeCnt[node.Type] + 1.0
		if node.Busy {
			utilPrint.Util[node.Type] = utilPrint.Util[node.Type] + 1.0
			bits = append(bits, '1')
		} else {
			bits = append(bits, '0')
		}
	}
	for nodeType, _ := range ObByType {
		utilPrint.Util[nodeType] = utilPrint.Util[nodeType] / typeCnt[nodeType]
	}
	utilPrint.Bmap = string(bits)
	out, err := json.Marshal(utilPrint)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(out))
}

func (n Node) ToString() string {
	return fmt.Sprintf("%s|%s|so=%d|su=%d|sock=%d|numa=%d|price=%.2f",
		n.Name, n.Type, n.ScaleOut, n.ScaleUp, n.Socket, n.NUMA, n.Price)
}

var Nordered []Node
var NodeMap map[string]Node

// NodeMu guards NodeMap: the matching goroutine updates a node's Busy flag
// while HTTP handlers and the utilization printer read the map (a map read or
// iteration during a write stops the process).
var NodeMu sync.RWMutex

// SetBusy records whether the provider (cloud_madcim) has lent node name out.
func SetBusy(name string, busy bool) {
	NodeMu.Lock()
	n := NodeMap[name]
	n.Busy = busy
	NodeMap[name] = n
	NodeMu.Unlock()
}

// LookupNode reads one node under NodeMu.
func LookupNode(name string) (Node, bool) {
	NodeMu.RLock()
	defer NodeMu.RUnlock()
	n, ok := NodeMap[name]
	return n, ok
}

var ObByName map[string]*matchingo.OrderBook
var ObByType map[string]*matchingo.OrderBook
var ObByTypeSO map[string]*matchingo.OrderBook           // type|so
var ObByTypeSOSU map[string]*matchingo.OrderBook         // type|so|su
var ObByTypeSOSUSock map[string]*matchingo.OrderBook     // type|so|su|sock
var ObByTypeSOSUSockNUMA map[string]*matchingo.OrderBook // type|so|su|sock|numa

type TradingAccount struct {
	AppId   string
	Orders  map[string]struct{}
	Ordermu sync.RWMutex
}

type RootInfo struct {
	TAID string
	Side matchingo.Side
	ROB  *matchingo.OrderBook
}

var Climu sync.RWMutex
var Clients = make(map[string]*TradingAccount)
var OrderRootBook = make(map[string]*RootInfo)

// RootMu guards OrderRootBook: the matching goroutine adds orders while HTTP
// handlers look up the MASTER order they reprice.
var RootMu sync.RWMutex

// LookupRoot returns the root book entry of an order.
func LookupRoot(id string) (*RootInfo, bool) {
	RootMu.RLock()
	defer RootMu.RUnlock()
	info, ok := OrderRootBook[id]
	return info, ok
}

// SetRoot records the root book entry of an order.
func SetRoot(id string, info *RootInfo) {
	RootMu.Lock()
	OrderRootBook[id] = info
	RootMu.Unlock()
}

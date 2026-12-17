package api

import (
	"context"
	"errors"
	"net/http"

	fcfs "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/fcfs"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

// MarketService answers questions about the cluster and its order books.
type MarketService struct {
}

// NewMarketService returns the market service.
func NewMarketService() *MarketService {
	return &MarketService{}
}

// ListNodes lists every node of the cluster with its type and position.
func (s *MarketService) ListNodes(ctx context.Context) (Result, error) {
	type InstrInfo struct {
		Name string `json:"NodeName"`
		Type string `json:"Type"`
		Geo  int    `json:"Geo"`
		Row  int    `json:"Row"`
		Rack int    `json:"Rack"`
		Slot int    `json:"Slot"`
	}
	var ilist = make([]InstrInfo, 0, len(shr.NodeMap))
	for name, v := range shr.NodeMap {
		ilist = append(ilist, InstrInfo{
			Name: name,
			Type: v.Type,
			Geo:  v.Geo,
			Row:  v.Row,
			Rack: v.Rack,
			Slot: v.Slot,
		})
	}
	return reply(http.StatusOK, ilist), nil
}

// BookDepth returns the price levels of one book (a node, or a type within a
// locality scope).
func (s *MarketService) BookDepth(ctx context.Context, bookName string, req GetOrderBookRequest) (Result, error) {
	var ok bool
	var relN *shr.Node
	var ob []*shr.Node
	var bookIdx string
	type BookMap struct {
		Name string
		Map  *map[string][]*shr.Node
	}
	var bookMap BookMap

	if req.Locality != ANYWHERE && req.Locality != "" {
		relN, ok = shr.NodeMap[req.RelTo]
		if !ok {
			return reply(http.StatusBadRequest, nil), errors.New("Could not find RelNode " + req.RelTo)
		}
	}

	fcfs.Sched.Mu.RLock()
	defer fcfs.Sched.Mu.RUnlock()
	var queues map[string][]*shr.Claim
	switch req.Locality {
	case ANYWHERE:
		bookIdx = bookName
		bookMap = BookMap{"ObByType", &fcfs.Sched.Cluster.ByType}
		queues = fcfs.Sched.QType
	case SCALE_OUT:
		bookIdx = shr.MakeSOKey(relN)
		bookMap = BookMap{"ObByTypeSO", &fcfs.Sched.Cluster.ByTypeSO}
		queues = fcfs.Sched.QTypeSO
	case SCALE_UP:
		bookIdx = shr.MakeSOSUKey(relN)
		bookMap = BookMap{"ObByTypeSOSU", &fcfs.Sched.Cluster.ByTypeSOSU}
		queues = fcfs.Sched.QTypeSOSU
	case SAME_SOCKET:
		bookIdx = shr.MakeSOSUSockKey(relN)
		bookMap = BookMap{"ObByTypeSOSUSock", &fcfs.Sched.Cluster.ByTypeSOSUSock}
		queues = fcfs.Sched.QTypeSOSUSock
	case SAME_NUMA:
		bookIdx = shr.MakeSOSUSockNUMAKey(relN)
		bookMap = BookMap{"ObByTypeSOSUSockNUMA", &fcfs.Sched.Cluster.ByTypeSOSUSockNUMA}
		queues = fcfs.Sched.QTypeSOSUSockNUMA
	case "":
		// Exact node: no phantom bid or ask (see fcfs.NodeDepth).
		d, ok := fcfs.Sched.NodeDepth(req.CallerAppId, bookName)
		if !ok {
			return reply(http.StatusBadRequest, nil), errors.New("Could not find node " + bookName)
		}
		return reply(http.StatusOK, d), nil
	default:
		return reply(http.StatusBadRequest, nil), errors.New("Unknown Locality: " + string(req.Locality))
	} // switch req.Locality

	ob, ok = (*bookMap.Map)[bookIdx]
	if !ok {
		return reply(http.StatusBadRequest, nil), errors.New("Could not find " + bookMap.Name + ": " + bookIdx)
	}

	return reply(http.StatusOK, fcfs.Sched.SetDepth(req.CallerAppId, ob, queues[bookIdx])), nil
}

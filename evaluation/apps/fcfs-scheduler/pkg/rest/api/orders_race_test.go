package api

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"

	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/fcfs-scheduler/pkg/shared"
)

// The order list is encoded after ListOrders returns, while the matching
// goroutine adds orders to the account (it holds Ordermu while it does). The
// response must not be the live map, or encoding it can stop the exchange
// ("concurrent map iteration and map write"); run with -race.
func TestGetTradeOrdersCopiesUnderLock(t *testing.T) {
	const id = "orders-race-test"
	ta := &shr.TradingAccount{AppId: "test", Orders: map[string]struct{}{}}
	shr.Climu.Lock()
	shr.Clients[id] = ta
	shr.Climu.Unlock()
	defer func() { shr.Climu.Lock(); delete(shr.Clients, id); shr.Climu.Unlock() }()

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ta.Ordermu.Lock()
			ta.Orders[fmt.Sprint(i)] = struct{}{}
			if i%50 == 49 {
				for k := range ta.Orders {
					delete(ta.Orders, k)
				}
			}
			ta.Ordermu.Unlock()
		}
	}()
	s := &OrderService{}
	for i := 0; i < 2000; i++ {
		res, err := s.ListOrders(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := json.Marshal(res.Body); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}

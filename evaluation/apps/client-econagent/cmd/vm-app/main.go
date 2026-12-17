package main

import (
	"context"
	"log"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	vm_style "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/pricing/vm-style"
)

func main() {
	reg := EA.Registry{
		CalcPrice: vm_style.Calc,
		ExplainPrice: func(n EA.NodeSpec, b EA.OrderBook, action string, price float64) EA.PriceDecision {
			return EA.PriceDecision{
				PolicyID: "vm-style", PolicyVersion: "v1", Action: action, Node: n,
				MarketInputs: b, Price: price,
				Inputs: map[string]any{"best_bid": b.BestBid, "best_ask": b.BestAsk},
				Rationale: []string{"midpoint-with-bid-skew-and-two-unit-cap"},
			}
		},
	}
	opts := EA.FromFlags(reg)
	agent, err := EA.New(context.Background(), opts)
	if err != nil { log.Fatal(err) }
	defer agent.Stop()

	agent.Serve(":8080")
	select {}
}

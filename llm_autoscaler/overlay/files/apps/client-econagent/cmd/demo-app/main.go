package main

// All Price-Time calcualtions are made here. EA provides the interface for translating bids to market orders
// Resource Utility is handled in the Design-Under-Test (DUT)

import (
	"context"
	"log"
    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	reconfig_cost "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/pricing/reconfig_cost"
	AFfsm "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
)

var agent EA.EA;

var DUT *AFfsm.RandomSimulator;

var price_of_util map[string]float64

func Price (n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
    reconfCost := reconfig_cost.Reconfig_cost_redundancy(n, b, gs, DUT) 
    marginalPrice := DUT.Profiled_marginal_util_availability(n, gs) * price_of_util["availability"]
    var retPrice float64
    if gs == "GROW" { retPrice =  marginalPrice - reconfCost }
    if gs == "SHRINK" { retPrice = marginalPrice + reconfCost }
    return retPrice
}

func main() {

    price_of_util = make(map[string]float64)
    price_of_util["availability"] = 4.0

	reg := EA.Registry{
		CalcPrice: func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
			bidPrice := Price(n, b, gs)
			//if bidPrice > b.BestBid {
			//	return b.BestBid * 1.01 // LULD
			//}
			return bidPrice
		},
	}

	opts := EA.FromFlags(reg)
	agent, err := EA.New(context.Background(), opts)
	if err != nil {
		log.Fatal(err)
	}

	DUT = AFfsm.NewRandomSimulator(1)
    
    ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	defer func() {
		agent.Stop()
		DUT.Stop()
	}()

	go agent.Serve(":8080")
	go DUT.Simulate(ctx)

	select {} // keep main alive
}

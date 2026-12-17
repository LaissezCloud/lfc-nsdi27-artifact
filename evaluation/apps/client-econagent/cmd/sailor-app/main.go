package main

// All Price-Time calcualtions are made here. EA provides the interface for translating bids to market orders
// Resource Utility is handled in the Design-Under-Test (DUT)

import (
	"context"
	"log"
	"fmt"
    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	AFsailor "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/sailor-planner"
)

var agent EA.EA;

var DUT *AFsailor.Sailor;

var price_of_util map[string]float64

func Price (n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
    // if nobody is selling, make estimates on the best bid:
    var goingPrice = b.BestAsk
    if goingPrice == -1 { goingPrice = b.BestBid }
    reconfCost := DUT.Cold_start_time(n)*goingPrice  // shrink and continue model, at max, cold start cost
    //log.Printf("Grow shrink is            : %s", gs)
    //log.Printf("Going Price is            : %s", goingPrice)
    //log.Printf("reconfig_cost is          : %f", reconfCost)
    n.NodeType = "A100-40"
    n.Locality = "us-central1-a"
    base_tput, new_tput := DUT.Profiled_marginal_util_tput(n, gs)
    //log.Printf("Profiled_base_tput is     : %f", base_tput)
    //log.Printf("Profiled_new_tput is      : %f", new_tput)

    marginal_tput := new_tput - base_tput 
    //log.Printf("Profiled_marginal_tput is : %f", marginal_tput)
    price_per_tput := DUT.Price_per_tput()
    //remain_budget := DUT.Remaining_budget()
    //remain_work   := DUT.Remaining_work()
    //log.Printf("--------_remain_budget is : %f", remain_budget)
    //log.Printf("--------_remain_work is   : %f", remain_work)
    //marginalPrice := (marginal_tput * remain_budget)/remain_work // - curr_cost_per_time
    marginalPrice := marginal_tput * price_per_tput // - same as above
    // for whatever reason, adding the node decreases our marginal utility, set to 0
    if marginalPrice < 0 { marginalPrice = 0 }
    //log.Printf("Marginal Price is         : %f", marginalPrice)


    //TODO: marginalPrice := pay_for_target_tput * min(marginal_tput, target_tput - curr_tput)/target_tput

    // hard budget constraints
    valueOfn := marginalPrice
    //// soft budget constraints
    //valueOfn := marginalPrice + marginalPenalty

    var retPrice float64
    if gs == "GROW" { retPrice =  valueOfn - reconfCost - (DUT.Time_till_next_checkpoint(n)*goingPrice) }
    if gs == "SHRINK" { retPrice = valueOfn + (DUT.Time_since_last_checkpoint(n)*goingPrice)}

    //log.Printf("-----------------retprice is : %f", retPrice)
    retPrice = max(float64(0.01), retPrice) // incase reconfCost is higher than value of the unit
    // had to set price to 0.01 bc matching algo treats zero price as market orders. need to fix that later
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

    initialCluster := map[string]int{
        "A100-40_us-central1-a": 3,
        "A100-40_us-central1-b": 4,
    }
    log.Printf("[TEST] initial_cluster: base=%v", initialCluster)
	DUT = AFsailor.NewSailor(fmt.Sprintf("http://%s-splanner",opts.AppName), "9000", initialCluster)
    
    ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	defer func() {
		agent.Stop()
		DUT.Stop()
	}()

	go agent.Serve(":8080")
	DUT.Run(ctx)
    
    //// --- TEST: verify Python planner RPC path ------------------

    //testNode := EA.NodeSpec{
    //    NodeType: "A100-40",
    //    Locality: "us-central1-a",       // or "us-central1-a" if that's what your planner expects
    //    Meta:     map[string]any{},
    //}

    //base, new := DUT.Profiled_marginal_util_tput(testNode, "GROW")
    //log.Printf("[TEST] marginal_tput(GROW): base=%f new=%f delta=%f",
    //    base, new, new-base)

    //baseS, newS := DUT.Profiled_marginal_util_tput(testNode, "SHRINK")
    //log.Printf("[TEST] marginal_tput(SHRINK): base=%f new=%f delta=%f",
    //    baseS, newS, newS-baseS)

    //// -----------------------------------------------------------
}

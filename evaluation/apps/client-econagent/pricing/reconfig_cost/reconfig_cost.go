package reconfig_cost

import (
    EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	AFfsm "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
)

func Reconfig_cost_checkpointing (n EA.NodeSpec, b EA.OrderBook, gs string, s AFfsm.Simulator) float64 {
    var retCost float64
    if gs == "GROW" { retCost = s.Time_till_next_checkpoint(n)*b.BestBid } 
    if gs == "SHRINK" { retCost = s.Time_since_last_checkpoint(n)*b.BestBid } 
    return retCost;
}

func Reconfig_cost_redundancy (n EA.NodeSpec, b EA.OrderBook, gs string, s AFfsm.Simulator) float64 {
    var retCost float64
    if gs == "GROW" { if s.In_redundant_buffer_zone(n)  { retCost = s.Cold_start_time(n)*b.BestBid } else { retCost = 0.0 } } 
    if gs == "SHRINK" { if s.In_redundant_buffer_zone(n) { retCost = Reconfig_cost_checkpointing(n, b, gs, s) } else { retCost = 0.0 }}
    return retCost;
}

func Reconfig_cost_shrinkNcont (n EA.NodeSpec, b EA.OrderBook, gs string, s AFfsm.Simulator) float64 {
    var retCost float64
    if gs == "GROW" { retCost = s.Cold_start_time(n)*b.BestBid } 
    if gs == "SHRINK" { retCost = 0.0 }
    return retCost;
}


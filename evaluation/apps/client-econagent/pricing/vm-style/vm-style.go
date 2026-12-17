package vm_style

import EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"

func Calc(node EA.NodeSpec, book EA.OrderBook, gs string) float64 {
	bb, ba := book.BestBid, book.BestAsk
	if ba > 0 && bb > 0 && gs == "GROW"{
		// midpoint with mild skew toward bid (reduce overpay)
		p := bb + 0.4*(ba-bb)
		// cap max step from bid
		maxStep := 2.0
		if p-bb > maxStep { p = bb + maxStep }
		return round2(p)
	}
	if ba > 0 { return round2(ba * 0.985) }
	if bb > 0 { return round2(bb + 0.25) }
	return 1.5
}

func round2(x float64) float64 { return float64(int64(x*100+0.5)) / 100 }

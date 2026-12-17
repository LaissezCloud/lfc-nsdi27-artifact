package spot_style

import EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"

func Calc(node EA.NodeSpec, book EA.OrderBook, gs string) float64 {
	if book.BestAsk > 0 {
		return trim2(book.BestAsk * 0.99)
	}
	if book.BestBid > 0  && gs == "SHRINK" {
		return trim2(book.BestBid + 1)
	}
	return 1
}

func trim2(x float64) float64 { return float64(int64(x*100)) / 100 }

package main

// All Price-Time calcualtions are made here. EA provides the interface for translating bids to market orders
// Resource Utility is handled in the Design-Under-Test (DUT)

import (
	"context"
	AFfsm "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

var agent EA.EA

var DUT *AFfsm.BatchSLOSimulator

var price_of_util map[string]float64

// selectPricing chooses the market bidding behavior via BATCH_APP_PRICING, so
// the SAME batch SLO workload can run spot-like, on-demand-like, or
// price-aware ("ours") under one lfc scheduler. Unset => price-aware. All three are limit
// strategies on the same LaissezCloud interface; every bid is a per-tick RATE
// derived from the tenant's budget (fsms/ratebid.go):
//
//	ondemand -> buy at a limit fixed up front from the budget (Static_limit)
//	            and never sell until the task is done (infinite ask): the
//	            rent it pays is whatever rivals bid, so it keeps the node but
//	            can exhaust its budget under contention.
//	spot     -> buy at a lower limit, BATCH_APP_SPOT_BID_FRAC (60%) of the
//	            on-demand limit, and sell at a limit close to it
//	            (BATCH_APP_SPOT_SELL_MARGIN x that limit): the node is
//	            reclaimed as soon as anyone outbids that limit, and the rent is
//	            capped by it.
//	ours     -> re-evaluate the value of every node each tick from the
//	            remaining budget, work and deadline (Price below).
//
// All modes buy only nodes that close the deadline gap: the FSM keeps
// requesting up to its node cap, and the price is what decides.
func selectPricing() func(EA.NodeSpec, EA.OrderBook, string) float64 {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("BATCH_APP_PRICING"))) {
	case "spot":
		return func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
			limit := spotBidFraction() * DUT.Static_limit(n)
			if gs == "SHRINK" {
				if DUT.NodePricingProtected(n) {
					return max(max(b.BestBid, b.BestAsk, b.Rent), 1.0) + 0.01
				}
				return max(0.01, spotSellMargin()*limit)
			}
			if DUT.Useful_rate(n, gs) <= 0 {
				return 0.01 // closes no gap: do not buy it
			}
			return max(0.01, limit)
		}
	case "vm", "ondemand", "on-demand":
		return func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
			if gs == "SHRINK" {
				return neverSellAsk // hold to completion
			}
			if DUT.Useful_rate(n, gs) <= 0 {
				return 0.01
			}
			return max(0.01, DUT.Static_limit(n))
		}
	default: // "lfc" / "ours" / unset
		return func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 { return Price(n, b, gs) }
	}
}

// neverSellAsk is an ask no counterparty will ever cross, so the EA's
// auto-shrink (which fires when ask < BestBid) never triggers.
const neverSellAsk = 1e12

const defaultSpotBidFraction = 0.60

// spotBidFraction is spot's buy limit as a fraction of the on-demand limit.
// Override with BATCH_APP_SPOT_BID_FRAC.
func spotBidFraction() float64 {
	return envFraction("BATCH_APP_SPOT_BID_FRAC", defaultSpotBidFraction)
}

// spotSellMargin is spot's sell limit as a multiple of its buy limit ("sell at
// a limit close to that low limit"); 1.0 = exactly its buy limit, so any bid
// above what spot itself pays reclaims the node. Override with
// BATCH_APP_SPOT_SELL_MARGIN.
func spotSellMargin() float64 {
	return envFraction("BATCH_APP_SPOT_SELL_MARGIN", 1.0)
}

func envFraction(name string, def float64) float64 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || v <= 0 {
		log.Printf("[pricing] invalid %s=%q; using %.2f", name, raw, def)
		return def
	}
	return v
}

// Price is the budget-aware ("ours") policy: a budget-driven per-tick rate
// (fsms/ratebid.go). The value of a unit of remaining work is the remaining
// budget per unit of remaining work; a node is worth that times the work per
// tick it contributes toward the deadline (GROW) or the shortfall its loss
// would open (SHRINK), net of the checkpoint-restart stall, per tick of the
// time it is held. A node that closes no gap is bid at the floor (not
// bought); a held node that opens no gap is asked at the floor (released):
// the tenant consumes the least it can while still meeting its deadline.
//
// A node that still closes the gap is never given up for price: the tenant
// holds it as long as it can pay the rent (the FSM stops it when it cannot).
func Price(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	if gs == "SHRINK" && DUT.NodePricingProtected(n) {
		return max(max(b.BestBid, b.BestAsk, b.Rent), 1.0) + 0.01
	}
	if DUT.Node_redundant(n) {
		return 0.01
	}
	valuePerWork := DUT.Value_per_work()
	useful := DUT.Useful_rate(n, gs)
	// The value of what n contributes, scaled by urgency (deadline rule 2, fsms/deadline.go).
	// 0.01 floor: the matching engine treats a zero price as a market order.
	retPrice := max(0.01, DUT.UrgentBid(n, gs))
	if gs == "SHRINK" && useful > 0 && (!DUT.CanPauseAt(b.Rent) || DUT.KeepAccepted(n, b.Rent)) {
		retPrice = max(retPrice, max(b.BestBid, b.BestAsk, b.Rent)+0.01) // needed: hold while the budget lasts
	}
	if gs == "SHRINK" && DUT.Surplus(n, gs) && DUT.KeepAccepted(n, b.Rent) {
		retPrice = max(retPrice, b.Rent+0.01) // it makes the job faster: keep at the accepted rent
	}
	// Far enough ahead (deadline rule 3): ask the node's current value, so
	// the EA gives it up when another tenant bids more, and pause.
	if gs == "SHRINK" {
		DUT.NotePause(n, retPrice, b.Rent)
	}
	log.Printf("[batch-app pricing] gs=%s node=%s bestBid=%.3f bestAsk=%.3f gap=%.3f value_per_work=%.4f useful_rate=%.3f urgency=%.3f budget=%.2f work2do=%.2f remain_time=%d price=%.3f",
		gs, n.NodeType, b.BestBid, b.BestAsk, DUT.Current_utility_gap(), valuePerWork, useful, DUT.Urgency(), DUT.Remaining_budget(), DUT.Remaining_work(), DUT.Remaining_time(), retPrice)
	return retPrice
}

// postedInputs: the tenant's facts for the posted-price rule (FCFS arms,
// rule in ea/posted.go).
func postedInputs(n EA.NodeSpec, gs string) EA.PostedInputs {
	return EA.PostedInputs{
		Useful:    !DUT.Node_redundant(n) && (DUT.Useful_rate(n, gs) > 0 || DUT.Surplus(n, gs)),
		Protected: gs == "SHRINK" && DUT.NodePricingProtected(n),
		Budget:    DUT.Remaining_budget(),
		HoldTicks: DUT.Hold_ticks(n),
	}
}

func TraceInit() func(context.Context) error {

	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	te, err := otlptracegrpc.New(context.Background(),
		otlptracegrpc.WithEndpoint("otlp_col:4317"),
		otlptracegrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}

	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(te, sdktrace.WithBatchTimeout(time.Second)),
	)
	otel.SetTracerProvider(tp)

	EA.Tracer = tp.Tracer("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent")

	me, err := otlpmetricgrpc.New(context.Background(),
		otlpmetricgrpc.WithEndpoint("otlp_col:4317"),
		otlpmetricgrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}

	mp := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(me, sdkmetric.WithInterval(5*time.Second))),
	)
	otel.SetMeterProvider(mp)

	EA.Meter = mp.Meter("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent")

	return func(ctx context.Context) error {
		merr := mp.Shutdown(ctx)
		terr := tp.Shutdown(ctx)
		if merr != nil {
			return merr
		}
		return terr
	}
}

func main() {

	_ = TraceInit()

	price_of_util = make(map[string]float64)
	price_of_util["availability"] = 4.0

	reg := EA.Registry{
		CalcPrice:    selectPricing(),
		PostedInputs: postedInputs,
		ExplainPrice: func(n EA.NodeSpec, b EA.OrderBook, action string, price float64) EA.PriceDecision {
			return EA.PriceDecision{
				PolicyID: "batch-slo", PolicyVersion: "v1", Action: action, Node: n, MarketInputs: b, Price: price,
				Inputs:    map[string]any{"utility_gap": DUT.Current_utility_gap(), "value_per_work": DUT.Value_per_work(), "remaining_budget": DUT.Remaining_budget(), "best_bid": b.BestBid, "best_ask": b.BestAsk},
				Rationale: []string{"batch-slo-budget-rate-bid-net-of-reconfiguration"},
			}
		},
	}

	opts := EA.FromFlags(reg)
	opts.StepDriven = true // the simulator steps the EA once per tick (ea/loop.go runStepped)
	agent, err := EA.New(context.Background(), opts)
	if err != nil {
		log.Fatal(err)
	}

	DUT = AFfsm.NewBatchSLOSimulator(1, true)
	DUT.PrintInfo()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	defer func() {
		agent.Stop()
		DUT.Stop()
	}()

	go agent.Serve(":8080")
	DUT.Simulate(ctx)
}

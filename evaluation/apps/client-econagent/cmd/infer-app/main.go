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

var DUT *AFfsm.LLMInferSimulator

var price_of_util map[string]float64

// selectPricing chooses the market bidding behavior via INFER_APP_PRICING, so
// the SAME inference workload can run spot-like, on-demand-like, or
// price-aware ("ours") under one lfc scheduler, as in cmd/batch-app. Unset =>
// price-aware.
//
//	ondemand -> buy at a limit fixed up front from the budget (Static_limit)
//	            and never sell: it keeps the replica and pays whatever rivals
//	            bid, so it can exhaust its budget under contention.
//	spot     -> buy at INFER_APP_SPOT_BID_FRAC of that limit and sell at
//	            INFER_APP_SPOT_SELL_MARGIN x its own limit, so the replica is
//	            reclaimed as soon as anyone outbids it.
//	ours     -> re-evaluate every replica each tick (Price below).
func selectPricing() func(EA.NodeSpec, EA.OrderBook, string) float64 {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("INFER_APP_PRICING"))) {
	case "spot":
		return func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
			limit := spotBidFraction() * DUT.Static_limit(n)
			if gs == "SHRINK" {
				// Only a starting node is protected. The last node is not: spot gives no
				// guarantee, so any bid above its limit reclaims it.
				if DUT.NodeStarting(n) {
					return max(max(b.BestBid, b.BestAsk, b.Rent), 1.0) + 0.01
				}
				return max(0.01, spotSellMargin()*limit)
			}
			if DUT.Useful_rate(n, gs) <= 0 {
				return 0.01 // adds no throughput the service needs: do not buy it
			}
			return max(0.01, limit)
		}
	case "vm", "ondemand", "on-demand":
		return func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
			if gs == "SHRINK" {
				return neverSellAsk // hold for the whole run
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
// Override with INFER_APP_SPOT_BID_FRAC.
func spotBidFraction() float64 {
	return envFraction("INFER_APP_SPOT_BID_FRAC", defaultSpotBidFraction)
}

// spotSellMargin is spot's sell limit as a multiple of its buy limit; 1.0 = any
// bid above what spot itself pays reclaims the replica. Override with
// INFER_APP_SPOT_SELL_MARGIN.
func spotSellMargin() float64 {
	return envFraction("INFER_APP_SPOT_SELL_MARGIN", 1.0)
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

// Price is the budget-driven per-tick rate bid (fsms/ratebid.go): the value
// of a unit of work -- the budget per tick the tenant can spend over the
// throughput it needs -- times the throughput the replica adds toward the
// backlog (GROW) or the shortfall its removal would open (SHRINK), net of the
// cold-start stall. The market charges the best outstanding bid per tick, so
// this is a rate, not a total.
func Price(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	if gs == "SHRINK" && DUT.NodePricingProtected(n) {
		return max(max(b.BestBid, b.BestAsk, b.Rent), 1.0) + 0.01
	}
	valuePerWork := DUT.Value_per_work()
	useful := DUT.Useful_rate(n, gs)
	// 0.01 floor: the matching engine treats a zero price as a market order.
	retPrice := max(0.01, valuePerWork*useful)
	log.Printf("[infer-app pricing] gs=%s node=%s bestBid=%.3f bestAsk=%.3f required=%.3f committed=%.3f value_per_work=%.4f useful_rate=%.3f budget=%.2f price=%.3f mu=%.3f",
		gs, n.NodeType, b.BestBid, b.BestAsk, DUT.Required_work_per_time(), DUT.Committed_work_per_time(), valuePerWork, useful, DUT.Remaining_budget(), retPrice, DUT.Pace_multiplier())
	return retPrice
}

// postedInputs: the tenant's facts for the posted-price rule (FCFS arms,
// rule in ea/posted.go).
func postedInputs(n EA.NodeSpec, gs string) EA.PostedInputs {
	return EA.PostedInputs{
		Useful:    DUT.Useful_rate(n, gs) > 0,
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
	price_of_util["prompt_token"] = 0.02
	price_of_util["completion_token"] = 0.30

	reg := EA.Registry{
		CalcPrice:    selectPricing(),
		PostedInputs: postedInputs,
	}

	opts := EA.FromFlags(reg)
	opts.StepDriven = true // the simulator steps the EA once per tick (ea/loop.go runStepped)
	agent, err := EA.New(context.Background(), opts)
	if err != nil {
		log.Fatal(err)
	}

	DUT = AFfsm.NewLLMInferSimulator(1, false)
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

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

var DUT *AFfsm.FTTrainSimulator

var price_of_util map[string]float64

func Price(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	return DUT.CalcNodePrice(n, b, gs)
}

// selectPricing chooses the market bidding behavior via TRAIN_APP_PRICING, as
// in cmd/batch-app. Unset => price-aware.
//
//	ondemand -> buy at a limit fixed up front from the budget (Static_limit)
//	            and never sell, so an epoch is never lost to a price spike.
//	spot     -> buy at TRAIN_APP_SPOT_BID_FRAC of that limit and sell at
//	            TRAIN_APP_SPOT_SELL_MARGIN x its own limit: being outbid
//	            mid-epoch throws away that epoch's progress.
//	ours     -> re-evaluate every node each tick (CalcNodePrice).
func selectPricing() func(EA.NodeSpec, EA.OrderBook, string) float64 {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("TRAIN_APP_PRICING"))) {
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
				return 0.01 // adds nothing this epoch needs: do not buy it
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
// Override with TRAIN_APP_SPOT_BID_FRAC.
func spotBidFraction() float64 {
	return envFraction("TRAIN_APP_SPOT_BID_FRAC", defaultSpotBidFraction)
}

// spotSellMargin is spot's sell limit as a multiple of its buy limit; 1.0 = any
// bid above what spot itself pays reclaims the node. Override with
// TRAIN_APP_SPOT_SELL_MARGIN.
func spotSellMargin() float64 {
	return envFraction("TRAIN_APP_SPOT_SELL_MARGIN", 1.0)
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

// postedInputs: the tenant's facts for the posted-price rule (FCFS arms,
// rule in ea/posted.go).
func postedInputs(n EA.NodeSpec, gs string) EA.PostedInputs {
	return EA.PostedInputs{
		Useful:    DUT.Useful_rate(n, gs) > 0 || DUT.Surplus(n, gs),
		Protected: gs == "SHRINK" && DUT.NodePricingProtected(n),
		Budget:    DUT.RunBudgetLeft(), // run budget, as lfc and the ledger
		HoldTicks: DUT.RunHoldTicks(n),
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
				PolicyID: "ft-train", PolicyVersion: "v1", Action: action, Node: n, MarketInputs: b, Price: price,
				Inputs: map[string]any{"best_bid": b.BestBid, "best_ask": b.BestAsk},
				Rationale: []string{"fault-tolerant-training-policy-evaluation"},
			}
		},
	}

	opts := EA.FromFlags(reg)
	opts.StepDriven = true // the simulator steps the EA once per tick (ea/loop.go runStepped)
	agent, err := EA.New(context.Background(), opts)
	if err != nil {
		log.Fatal(err)
	}

	DUT = AFfsm.NewFTTrainSimulator(1)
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

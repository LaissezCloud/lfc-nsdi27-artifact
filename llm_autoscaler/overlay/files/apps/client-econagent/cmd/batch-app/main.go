package main

// All Price-Time calcualtions are made here. EA provides the interface for translating bids to market orders
// Resource Utility is handled in the Design-Under-Test (DUT)

import (
	"context"
	AFfsm "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"log"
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

func Price(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	marketPrice := b.BestAsk
	if marketPrice <= 0 {
		marketPrice = b.BestBid
	}
	if marketPrice <= 0 {
		marketPrice = 1.0
	}
	if gs == "SHRINK" && DUT.NodePricingProtected(n) {
		return max(max(b.BestBid, b.BestAsk), 1.0) + 0.01
	}

	marginalUtility := DUT.Profiled_marginal_utility(n, gs)
	currentGap := DUT.Current_utility_gap()
	valuePerGap := DUT.Value_per_utility_gap()
	monetaryValue := 0.0

	switch gs {
	case "GROW":
		reducedGap := max(0.0, currentGap-marginalUtility)
		valuePerGap = DUT.Value_per_utility_gap_for_gap(currentGap)
		monetaryValue = valuePerGap * (currentGap - reducedGap)
	case "SHRINK":
		increasedGap := currentGap + marginalUtility
		valuePerGap = DUT.Value_per_utility_gap_for_gap(increasedGap)
		monetaryValue = valuePerGap * (increasedGap - currentGap)
	}

	if DUT.Node_redundant(n) {
		return 0.01
	}

	reconfTime := DUT.Cold_start_time(n)
	if gs == "GROW" {
		reconfTime += DUT.Time_since_last_checkpoint(n)
	}
	if gs == "SHRINK" {
		reconfTime += DUT.Time_till_next_checkpoint(n)
	}
	reconfTime *= DUT.PricingReconfigScale()

	retPrice := monetaryValue - (reconfTime * marketPrice)
	retPrice = max(0.01, retPrice)
	log.Printf("[batch-app pricing] gs=%s node=%s market=%.3f gap=%.3f marginal=%.3f value=%.3f reconf=%.3f price=%.3f",
		gs, n.NodeType, marketPrice, currentGap, marginalUtility, monetaryValue, reconfTime, retPrice)
	return retPrice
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
		CalcPrice: func(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
			bidPrice := Price(n, b, gs)
			//if bidPrice > b.BestBid {
			//	return b.BestBid * 1.01 // LULD
			//}
			return bidPrice
		},
		ExplainPrice: func(n EA.NodeSpec, b EA.OrderBook, action string, price float64) EA.PriceDecision {
			return EA.PriceDecision{
				PolicyID: "batch-slo", PolicyVersion: "v1", Action: action, Node: n, MarketInputs: b, Price: price,
				Inputs: map[string]any{"utility_gap": DUT.Current_utility_gap(), "value_per_gap": DUT.Value_per_utility_gap(), "best_bid": b.BestBid, "best_ask": b.BestAsk},
				Rationale: []string{"batch-slo-marginal-utility-minus-reconfiguration-cost"},
			}
		},
	}

	opts := EA.FromFlags(reg)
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

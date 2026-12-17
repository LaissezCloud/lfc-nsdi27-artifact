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

var DUT *AFfsm.LLMInferSimulator

var price_of_util map[string]float64

func Price(n EA.NodeSpec, b EA.OrderBook, gs string) float64 {
	// if nobody is selling, make estimates on the best bid:
	var goingPrice = b.BestAsk
	if goingPrice <= 0 {
		goingPrice = b.BestBid
	}
	if goingPrice <= 0 {
		goingPrice = 1.0
	}
	if gs == "SHRINK" && DUT.NodePricingProtected(n) {
		return max(max(b.BestBid, b.BestAsk), 1.0) + 0.01
	}
	reconfCost := DUT.Cold_start_time(n) * DUT.PricingReconfigScale() * goingPrice // shrink and continue model, at max, cold start cost
	//log.Printf("Grow shrink is            : %s", gs)
	//log.Printf("Going Price is            : %s", goingPrice)
	//log.Printf("reconfig_cost is          : %f", reconfCost)

	base_tput, new_tput := DUT.Profiled_marginal_util_tput(n, gs)
	//log.Printf("Profiled_base_tput is     : %f", base_tput)
	//log.Printf("Profiled_new_tput is      : %f", new_tput)

	marginal_tput := new_tput - base_tput
	//log.Printf("Profiled_marginal_tput is : %f", marginal_tput)
	remain_work := DUT.Remaining_work(n)
	//log.Printf("--------_remain_work is   : %f", remain_work)
	avg_latency := DUT.SLO_latency()
	//log.Printf("--------_avg_latency is   : %f", avg_latency)
	//marginal_req_tput := (remain_work/avg_latency) - base_tput
	//log.Printf("Prof_marginal_req_tput is : %f", marginal_req_tput)

	var price_per_token float64
	//if DUT.Is_decode(n) {
	//    log.Printf("Decode Node : %s", n.NodeType)
	//    price_per_token = price_of_util["completion_token"]
	//} else {
	//    log.Printf("Prefill Node : %s", n.NodeType)
	//    price_per_token = price_of_util["prompt_token"]
	//}
	price_per_token = price_of_util["prompt_token"]

	slo_penalty_p_work := DUT.SLO_penalty()
	//log.Printf("--------_penalty_p_w is      : %f", slo_penalty_p_work)

	base_penalty := slo_penalty_p_work * (remain_work - (avg_latency * base_tput))
	new_penalty := slo_penalty_p_work * (remain_work - (avg_latency * new_tput))
	//log.Printf("--------_old_penalty is      : %f", base_penalty)
	//log.Printf("--------_new_penalty is      : %f", new_penalty)
	marginal_penalty := max(max(base_penalty, 0)-max(new_penalty, 0), 0)
	log.Printf("--------_marginal_penalty is : %f", marginal_penalty)
	marginalPenaltyPT := marginal_penalty / avg_latency
	log.Printf("--------_marginal_pen_p_t is : %f", marginalPenaltyPT)

	// hard budget constraints
	valueOfn := (marginal_tput * price_per_token) + marginalPenaltyPT
	log.Printf("valueOfn is : %f", valueOfn)

	var retPrice float64
	if gs == "GROW" {
		retPrice = valueOfn - reconfCost
	}
	if gs == "SHRINK" {
		retPrice = valueOfn
	}

	//log.Printf("-----------------retprice is : %f", retPrice)
	retPrice = min(max(float64(0.01), retPrice), 100) // incase reconfCost is higher than value of the unit
	// had to set price to 0.01 bc matching algo treats zero price as market orders. need to fix that later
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
	price_of_util["prompt_token"] = 0.02
	price_of_util["completion_token"] = 0.30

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

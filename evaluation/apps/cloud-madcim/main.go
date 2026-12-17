package main

// All Price-Time calcualtions are made here. MD provides the interface for translating bids to market orders
// Resource Utility is handled in the Design-Under-Test (DUT)

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	MD "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/madcim"
	TFfsm "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim/telemetry-fwks/fsms"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
	"github.com/google/uuid"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

var agent MD.MD

var DUT *TFfsm.TelemetrySimulator

//var DUT *TFfsm.FaultsSimulator;
//var DUT *TFfsm.NetworkCongestionSimulator;

// Unlike the client-econagent with its fsms, here there are no grow-shrink signals,
// FSMs just provide a telemetry reading which is converted to a price
// They ready in telemetry or trace data and supply CalcPrice which is used only
// to reprice existing orders.
// Reminder that MD goes through all existing orders which were originally set up
// during market initialization and are maintained through reparte trades on buy/sell.

var price_of_util map[string]float64

const MADCIMPowerPriceScaleEnv = "MADCIM_POWER_PRICE_SCALE"

// The operator's two price anchors, per node per tick, for an H100. The
// on-demand list is cluster.json's price (1.43; FCFS charges exactly that).
// The LaissezCloud operator opens below it (1.0) and its standing bid on a node
// it has sold -- the rent the holder pays when nobody else bids -- is the
// floor (0.5). The floor is the spot price the fcfs-preempt scheduler charges
// its preemptible tier (0.35 x 1.43 = 0.5005, rounded): keep MADCIM_FLOOR_RATE
// here consistent with --non-preempt-price-factor there.
const (
	madcimListRate         = 1.0 // opening ask (below the on-demand list)
	defaultMadcimFloorRate = 0.5 // standing buy-back = floor rent = today's spot
)

// madcimFloorRate is resolved in main() from MADCIM_FLOOR_RATE.
var madcimFloorRate = defaultMadcimFloorRate

// typePriceRatios scale both anchors by GPU type, relative to H100, following
// public on-demand price ratios (A100 ~0.6x, V100 ~0.3x, L4/A10 ~0.2x): a
// cheaper GPU is cheaper to rent, so a tenant that values it less than an
// H100 (every app model does) can still afford it.
// Override: MADCIM_TYPE_PRICE_RATIOS="A100=0.6,V100=0.3".
var typePriceRatios = map[string]float64{"H100": 1.0, "A100": 0.6, "V100": 0.3, "L4": 0.2, "A10": 0.2}

func loadTypePriceRatios() {
	for _, kv := range strings.Split(os.Getenv("MADCIM_TYPE_PRICE_RATIOS"), ",") {
		parts := strings.SplitN(strings.TrimSpace(kv), "=", 2)
		if len(parts) != 2 {
			continue
		}
		v, err := strconv.ParseFloat(strings.TrimSpace(parts[1]), 64)
		if err != nil || v <= 0 {
			log.Printf("cloud-madcim ignoring invalid MADCIM_TYPE_PRICE_RATIOS entry %q", kv)
			continue
		}
		typePriceRatios[strings.TrimSpace(parts[0])] = v
	}
}

// typePriceRatio maps an instrument ("A100_0001") or type ("A100") to its ratio.
func typePriceRatio(nodeType string) float64 {
	if r, ok := typePriceRatios[strings.SplitN(nodeType, "_", 2)[0]]; ok {
		return r
	}
	return 1.0
}

func emitMarketQuote(instrument string, price float64) {
	dashboard := os.Getenv("LC_DASHBOARD_URL")
	runID := os.Getenv("LC_RUN_ID")
	if dashboard == "" || runID == "" || price <= 0 {
		return
	}
	payload := map[string]any{
		"kind": "book_snapshot", "event_id": uuid.NewString(), "run_id": runID,
		"ts": time.Now().UTC().Format(time.RFC3339Nano), "application": "cloud_madcim",
		"source": "cloud_madcim", "instrument": instrument, "side": "ASK", "price": price,
		"visibility": "LFC exact-node sell book", "schema_version": 1,
	}
	go func() {
		body, _ := json.Marshal(payload)
		req, err := http.NewRequest(http.MethodPost, dashboard+"/events", bytes.NewReader(body))
		if err != nil { return }
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err == nil && resp != nil { resp.Body.Close() }
	}()
}

func loadEnvFloat(name string, fallback float64) float64 {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		log.Printf("cloud-madcim ignoring invalid %s=%q: %v", name, raw, err)
		return fallback
	}
	return value
}

// MADCIMPowerUtilRefEnv is the power utilisation at and below which the power
// term adds nothing: the row is priced at the floor. Above it the price rises
// by MADCIM_POWER_PRICE_SCALE per unit of utilisation. Default 0: scale x
// utilisation, from zero.
const MADCIMPowerUtilRefEnv = "MADCIM_POWER_UTIL_REF"

var powerUtilRef = 0.0

// powerPremium is the power term of a node's price: scale x the utilisation
// above the reference level, never negative: a premium for drawing more than
// normal power (paper, Design: the floor rises "as its power headroom
// shrinks").
func powerPremium(util, ref, scale float64) float64 {
	return max(0.0, util-ref) * scale
}

func Price(n MD.NodeSpec, b MD.OrderBook, gs string) float64 {
	powerScarcity := 1.0 - DUT.Get_watts(n)
	powerCost := powerPremium(powerScarcity, powerUtilRef, price_of_util["power"])
	faultCost := DUT.Get_faults(n) * price_of_util["faults"]
	congestCost := DUT.Get_congestion(n) * price_of_util["congestion"]
	//var bestPrice float64;
	//if gs == "GROW" { bestPrice = b.BestBid }
	//if gs == "SHRINK" { bestPrice = b.BestAsk }
	pricePoint := madcimFloorRate*typePriceRatio(n.NodeType) + powerCost + faultCost + congestCost
	fmt.Printf("%s TRACE | node: %s, price: %.2f, power(%.2f):%.2f, fault(%.2f):%.2f, congest(%.2f):%.2f\n",
		time.Now().Format("2006-01-02 15:04:05"),
		n.NodeType,
		pricePoint,
		price_of_util["power"], powerCost,
		price_of_util["faults"], faultCost,
		price_of_util["congestion"], congestCost)
	return pricePoint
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
	MD.Tracer = tp.Tracer("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/cloud-madcim")
	return func(ctx context.Context) error {
		return tp.Shutdown(ctx)
	}
}

func main() {
	_ = TraceInit()

	loadTypePriceRatios()
	madcimFloorRate = loadEnvFloat("MADCIM_FLOOR_RATE", defaultMadcimFloorRate)
	log.Printf("cloud-madcim floor rate %.4f per H100-tick (default %.4f)",
		madcimFloorRate, defaultMadcimFloorRate)
	price_of_util = make(map[string]float64)
	price_of_util["power"] = loadEnvFloat(MADCIMPowerPriceScaleEnv, 0.0)
	powerUtilRef = loadEnvFloat(MADCIMPowerUtilRefEnv, 0.0)
	log.Printf("cloud-madcim power price: %.4f x max(0, util - %.4f) per node-tick",
		price_of_util["power"], powerUtilRef)
	price_of_util["faults"] = 0.0
	price_of_util["congestion"] = 0.0

	reg := MD.Registry{
		CalcPrice: func(n MD.NodeSpec, b MD.OrderBook, gs string) float64 {
			bidPrice := Price(n, b, gs)
			emitMarketQuote(n.NodeType, bidPrice)
			//if bidPrice > b.BestBid {
			//	return b.BestBid * 1.01 // LULD
			//}
			return bidPrice
		},
	}

	opts := MD.FromFlags(reg)
	opts.AppName = "cloud_madcim"
	opts.StatePath = "MASTER"
	agent, err := MD.New(context.Background(), opts)
	if err != nil {
		log.Fatal(err)
	}

	DUT = TFfsm.NewTelemetrySimulator(1)

	init_instrum, err := agent.ListInstruments(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	for _, k := range init_instrum {
		DUT.C.Nodes[k.Name] = &TFfsm.MNodeInfo{
			Type: k.Type,
			Geo:  k.Geo,
			Row:  k.Row,
			Rack: k.Rack,
			Slot: k.Slot,
			Mtr: TFfsm.Metrics{
				EffectivePower:      1.0,
				EffectiveCompute:    1.0,
				EffectiveCongestion: 1.0,
			},
		}
		agent.SubmitSellL(MD.NodeSpec{NodeType: k.Name}, madcimListRate*typePriceRatio(k.Name), false, "")
	}

	defer func() {
		agent.Stop()
		DUT.Stop()
	}()

	go agent.Serve(":8080")
	go DUT.Simulate()

	select {} // keep main alive
}

package policyadapter

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	AF "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// eaListen is fixed: the simulators hardcode localhost:8080 for /events and /spend.
const eaListen = ":8080"

// RunLLMApp runs one simulated workload whose market policy is delegated to a
// telemetry-driven LLM sidecar. The FSM is the unchanged simulator with its
// built-in grow/shrink disabled; the only policy inputs the sidecar receives
// are OTLP metrics, and the only way it acts is POST /managed-plan.
//
// Flags match the handwritten apps (EA.FromFlags) so run_agents.py launches
// both identically. Experiment knobs come from the environment:
//
//	LLM_MAX_BID              absolute bid cap enforced here (default 0 = uncapped)
//	LLM_MIN_BID              minimum bid price (default 0.01)
//	LLM_STRICT_SEQUENCE      reject plans for stale snapshots (default false)
//	LLM_SHADOW_IMPERATIVE    keep the workload's own autoscaler running as a
//	                         shadow: its grow/shrink requests are recorded, never executed
//	LLM_BUDGET_HORIZON       total/epoch budget check: completion (default), deadline, or off
//	LLM_METRIC_INTERVAL      telemetry export interval (default 500ms)
//	LLM_AGENT_OTLP_ENDPOINT  agent OTLP gRPC endpoint (default derived from -app)
//	LLM_TRACES_ENDPOINT      trace collector (default otlp_col:4317, as handwritten apps)
func RunLLMApp(profile, appBase string) {
	server := flag.String("market", "localhost:4000", "Market server host:port (no scheme)")
	app := flag.String("app", "myapp", "App (docker container) name")
	tick := flag.Duration("tick", 3*time.Second, "Main loop tick interval")
	timeout := flag.Duration("timeout", 90*time.Second, "TTL for grow/shrink queue items")
	state := flag.String("state", "./ea_state.json", "Path to persist app/trading IDs")
	flag.Parse()

	maxBid := envFloat("LLM_MAX_BID", 0)
	minBid := envFloat("LLM_MIN_BID", 0.01)
	strict := envBool("LLM_STRICT_SEQUENCE", false)
	horizon, err := llmautoscaler.ParseBudgetHorizon(envString("LLM_BUDGET_HORIZON", string(llmautoscaler.HorizonCompletion)))
	if err != nil {
		log.Fatalf("[llm-app] LLM_BUDGET_HORIZON: %v", err)
	}
	validation := llmautoscaler.ValidationConfig{MinBidPrice: minBid, MaxBidPrice: maxBid, BudgetHorizon: horizon}
	interval := envDuration("LLM_METRIC_INTERVAL", 500*time.Millisecond)
	agentEndpoint := os.Getenv("LLM_AGENT_OTLP_ENDPOINT")
	if agentEndpoint == "" {
		host, err := AgentHostForApp(*app, appBase)
		if err != nil {
			log.Fatalf("[llm-app] %v; set LLM_AGENT_OTLP_ENDPOINT", err)
		}
		agentEndpoint = host + ":4317"
	}
	tracesEndpoint := envString("LLM_TRACES_ENDPOINT", "otlp_col:4317")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	shutdown := initTelemetryProviders(ctx, *app, profile, tracesEndpoint, agentEndpoint, interval)
	defer func() { _ = shutdown(context.Background()) }()

	reg := EA.Registry{CalcPrice: func(EA.NodeSpec, EA.OrderBook, string) float64 { return minBid }}
	agent, err := EA.New(ctx, EA.Options{ServerName: *server, ReqTimeout: *timeout, AppName: *app, TickInterval: *tick,
		StatePath: *state, AppRegistry: reg, ManagedPlans: true})
	if err != nil {
		log.Fatal(err)
	}

	var sim AF.ExternalPolicySimulator
	var printInfo func()
	switch profile {
	case "batch":
		s := AF.NewBatchSLOSimulator(1, true)
		sim, printInfo = s, s.PrintInfo
	case "infer":
		s := AF.NewLLMInferSimulator(1, false)
		sim, printInfo = s, s.PrintInfo
	case "train":
		s := AF.NewFTTrainSimulator(1)
		sim, printInfo = s, s.PrintInfo
	default:
		log.Fatalf("unsupported profile %q", profile)
	}
	// Shadow mode: the simulator keeps its own autoscaler, but its market client
	// is redirected to a recorder, so the imperative policy's intents are logged
	// while the LLM alone acts on the market.
	shadow := envBool("LLM_SHADOW_IMPERATIVE", false)
	if shadow {
		out, err := shadowLogFile(*state, *app)
		if err != nil {
			log.Fatalf("[llm-app] shadow log: %v", err)
		}
		defer out.Close()
		rec := StartShadowRecorder(sim, out)
		defer rec.Close()
		sim.SetEAEndpoint(rec.Endpoint())
		log.Printf("[llm-app] shadow imperative policy recording to %s (market requests suppressed)", rec.Endpoint())
	} else {
		sim = AF.EnableExternalPolicy(sim)
	}
	printInfo()

	source := &SnapshotSource{Sim: sim, Agent: agent}
	frameCfg := FrameConfig{App: *app, Profile: profile, MinBid: minBid, MaxBid: maxBid, BudgetHorizon: horizon}
	if err := StartTelemetry(ctx, otel.Meter("llm-app-policy"), func(ctx context.Context) (llmautoscaler.TelemetryFrame, error) {
		return source.Frame(ctx, frameCfg)
	}, interval); err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/", agent.Handler())
	mux.Handle("/managed-plan", ManagedPlanHandler(source, PlanExecutor{Agent: agent, Sim: sim}, PlanHandlerConfig{
		Strict: strict, Validation: validation, Record: agent.RecordPolicyEvent,
		PlanPending: func() bool { return sim.PolicyView().PlanAckPending },
	}))
	go func() {
		if err := http.ListenAndServe(eaListen, mux); err != nil {
			log.Fatalf("[llm-app] EA server: %v", err)
		}
	}()

	defer func() {
		agent.Stop()
		sim.Stop()
	}()
	sim.Simulate(ctx)
}

func initTelemetryProviders(ctx context.Context, app, profile, tracesEndpoint, agentEndpoint string, interval time.Duration) func(context.Context) error {
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{}))
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(
		attribute.String("service.name", app), attribute.String(llmautoscaler.ResourceApp, app),
		attribute.String(llmautoscaler.ResourceProfile, profile), attribute.String("run.id", envString("LC_RUN_ID", "unassigned")),
	))
	if err != nil {
		log.Fatal(err)
	}
	te, err := otlptracegrpc.New(ctx, otlptracegrpc.WithEndpoint(tracesEndpoint), otlptracegrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(te, sdktrace.WithBatchTimeout(time.Second)), sdktrace.WithResource(res))
	otel.SetTracerProvider(tp)
	EA.Tracer = tp.Tracer("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent")

	// Workload metrics go to the collector at the handwritten apps' cadence and
	// to the policy agent at the (much faster) decision cadence.
	collector, err := otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpoint(tracesEndpoint), otlpmetricgrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}
	policy, err := otlpmetricgrpc.New(ctx, otlpmetricgrpc.WithEndpoint(agentEndpoint), otlpmetricgrpc.WithInsecure())
	if err != nil {
		log.Fatal(err)
	}
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(collector, sdkmetric.WithInterval(5*time.Second))),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(policy, sdkmetric.WithInterval(interval), sdkmetric.WithTimeout(interval))),
	)
	otel.SetMeterProvider(mp)
	EA.Meter = mp.Meter("gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent")
	return func(ctx context.Context) error {
		return errors.Join(mp.Shutdown(ctx), tp.Shutdown(ctx))
	}
}

func envString(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func envFloat(name string, def float64) float64 {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		log.Fatalf("invalid %s=%q: %v", name, raw, err)
	}
	return v
}

func envBool(name string, def bool) bool {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		log.Fatalf("invalid %s=%q: %v", name, raw, err)
	}
	return v
}

func envDuration(name string, def time.Duration) time.Duration {
	raw := os.Getenv(name)
	if raw == "" {
		return def
	}
	v, err := time.ParseDuration(raw)
	if err != nil || v <= 0 {
		log.Fatalf("invalid %s=%q", name, raw)
	}
	return v
}

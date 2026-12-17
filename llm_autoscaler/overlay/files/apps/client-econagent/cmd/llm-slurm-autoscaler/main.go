package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	AF "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/fsms"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/policyadapter"
	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
	"go.opentelemetry.io/otel"
)

func main() {
	profile := flag.String("profile", "batch", "workload profile: batch, infer, or train")
	market := flag.String("market", "localhost:4000", "market host:port")
	app := flag.String("app", "llm-autoscaler", "market application name")
	eaListen := flag.String("ea-listen", ":18081", "EA listen address")
	modelEndpoint := flag.String("model-endpoint", "http://127.0.0.1:18080", "llama-server base URL")
	model := flag.String("model", "Qwen3-4B-Q4_K_M", "served model alias")
	statePath := flag.String("state", "./llm-ea-state.json", "EA state path")
	tick := flag.Duration("tick", 3*time.Second, "EA market loop interval")
	maxBid := flag.Float64("max-bid", 0, "optional absolute bid cap")
	preflight := flag.Bool("preflight", false, "validate model tool use for all profiles without market access")
	flag.Parse()
	client := llmautoscaler.NewClient(llmautoscaler.ClientConfig{Endpoint: *modelEndpoint, Model: *model, MaxToolRounds: 3, MaxTokens: 512})
	if *preflight {
		if err := runPreflight(context.Background(), client, *maxBid); err != nil {
			log.Fatal(err)
		}
		return
	}

	EA.Tracer = otel.Tracer("llm-slurm-autoscaler")
	EA.Meter = otel.Meter("llm-slurm-autoscaler")
	reg := EA.Registry{CalcPrice: func(EA.NodeSpec, EA.OrderBook, string) float64 { return 0.01 }}
	agent, err := EA.New(context.Background(), EA.Options{ServerName: *market, ReqTimeout: 90 * time.Second, AppName: *app,
		TickInterval: *tick, StatePath: *statePath, AppRegistry: reg, ManagedPlans: true})
	if err != nil {
		log.Fatal(err)
	}
	defer agent.Stop()
	agent.Serve(*eaListen)

	var sim AF.ExternalPolicySimulator
	switch *profile {
	case "batch":
		sim = AF.NewBatchSLOSimulator(1, false)
	case "infer":
		sim = AF.NewLLMInferSimulator(1, false)
	case "train":
		sim = AF.NewFTTrainSimulator(1)
	default:
		log.Fatalf("unsupported profile %q", *profile)
	}
	sim = AF.EnableExternalPolicy(sim)
	sim.SetEAEndpoint("http://127.0.0.1" + normalizeListen(*eaListen))
	sim.SetMarketEndpoint("http://" + *market)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); sim.Simulate(ctx); cancel() }()
	defer sim.Stop()

	controller := llmautoscaler.NewController(llmautoscaler.ControllerConfig{
		ReconcileInterval: 10 * time.Second, Cooldown: 10 * time.Second, DecisionTimeout: 8 * time.Second,
		RetryMin: time.Second, RetryMax: 10 * time.Second, Events: sim.PolicyEvents(),
		Validation: llmautoscaler.ValidationConfig{MinBidPrice: 0.01, MaxBidPrice: *maxBid},
		Record:     agent.RecordPolicyEvent,
	}, &policyadapter.SnapshotSource{Sim: sim, Agent: agent}, client, policyadapter.PlanExecutor{Agent: agent, Sim: sim})
	controllerErr := controller.Run(ctx)
	sim.Stop()
	if controllerErr != nil && ctx.Err() == nil {
		log.Fatal(controllerErr)
	}
	<-done
}

func runPreflight(ctx context.Context, client *llmautoscaler.Client, maxBid float64) error {
	for i, profile := range []string{"batch", "infer", "train"} {
		sequence := uint64(i + 1)
		kind := map[string]llmautoscaler.BudgetKind{"batch": llmautoscaler.BudgetTotal, "infer": llmautoscaler.BudgetRate, "train": llmautoscaler.BudgetEpoch}[profile]
		snapshot := llmautoscaler.Snapshot{Sequence: sequence, ObservedAt: time.Now().UTC(), Workload: llmautoscaler.WorkloadView{Profile: profile, Phase: "running", Metrics: map[string]float64{profile + ".remaining_work": 100}},
			Budget: llmautoscaler.BudgetEnvelope{Kind: kind, Remaining: 1000, MaxSpendRate: 100, RemainingHorizonTicks: 10, MaxAdditionalCommitment: 100, Currency: "credits"},
			Market: []llmautoscaler.MarketView{{NodeType: "H100", BestBid: 1, BestAsk: 2, Currency: "credits"}}, Profiles: []llmautoscaler.PerformanceProfile{{NodeType: "H100", Metrics: map[string]float64{"throughput_per_tick": 1}, ColdStartTicks: 2}}, MinNodes: 0, MaxNodes: 4}
		decisionCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		record, err := client.Decide(decisionCtx, snapshot)
		cancel()
		if err != nil {
			return fmt.Errorf("%s preflight decision: %w", profile, err)
		}
		if record.Latency >= 10*time.Second {
			return fmt.Errorf("%s preflight latency %s exceeds control interval", profile, record.Latency)
		}
		if err := llmautoscaler.ValidatePlan(snapshot, record.Plan, llmautoscaler.ValidationConfig{MinBidPrice: 0.01, MaxBidPrice: maxBid}); err != nil {
			return fmt.Errorf("%s preflight validation: %w", profile, err)
		}
		summary, _ := json.Marshal(map[string]any{"profile": profile, "latency_ms": record.Latency.Milliseconds(), "tool_calls": record.ToolCalls, "prompt_tokens": record.PromptTokens, "output_tokens": record.OutputTokens})
		fmt.Println(string(summary))
	}
	return nil
}

func normalizeListen(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return addr
	}
	if i := strings.LastIndex(addr, ":"); i >= 0 {
		return addr[i:]
	}
	return ":18081"
}

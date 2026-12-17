// Command llm-otel-agent is the continuously running LLM autoscaler sidecar for
// one simulated workload. It receives the workload's OTLP metrics, keeps a
// rolling conversation with the model, and posts market plans back to the
// workload's /managed-plan endpoint.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/llmautoscaler"
)

func main() {
	profile := flag.String("profile", "", "workload profile: batch, infer, or train")
	app := flag.String("app", "", "app container name whose telemetry to accept (resource attribute lc.app)")
	otlpListen := flag.String("otlp-listen", ":4317", "OTLP gRPC listen address")
	eaEndpoint := flag.String("ea-endpoint", "", "workload plan endpoint (default http://<app>:8080/managed-plan)")
	modelEndpoint := flag.String("model-endpoint", "http://127.0.0.1:8080", "OpenAI-compatible model server base URL")
	model := flag.String("model", "Qwen3-4B-Q4_K_M", "served model alias")
	windowHistory := flag.Int("window-history", 8, "telemetry windows in context")
	decisionHistory := flag.Int("decision-history", 4, "past decisions (with outcomes) in context")
	decisionTimeout := flag.Duration("decision-timeout", 3*time.Second, "model call timeout per decision")
	minInterval := flag.Duration("min-decision-interval", 0, "minimum time between decisions")
	maxTokens := flag.Int("max-tokens", 768, "max completion tokens per decision (a full 16-entry buy list needs ~400)")
	maxPromptChars := flag.Int("max-prompt-chars", 24000, "prompt size bound (oldest history is dropped first)")
	idleExit := flag.Duration("idle-exit", 30*time.Second, "exit after this long without telemetry")
	startupTimeout := flag.Duration("startup-timeout", 10*time.Minute, "exit if no telemetry ever arrives")
	out := flag.String("out", "", "decision JSONL log path (directories are created)")
	thinking := flag.String("thinking", "off", "Qwen3 reasoning: off (default), adaptive (only when a plan is required or after an invalid/rejected plan), or on")
	thinkingBudget := flag.Int("thinking-budget", 1024, "extra completion tokens allowed when thinking")
	thinkingTimeout := flag.Duration("thinking-timeout", 20*time.Second, "decision timeout when thinking")
	logThinking := flag.Bool("log-thinking", false, "include the model's reasoning text in every decision log record")
	logWindows := flag.Bool("log-windows", false, "include the window digest the model saw in every decision log record")
	preflight := flag.Bool("preflight", false, "run synthetic decisions for -profile against the model and exit; never contacts a workload")
	flag.Parse()

	switch *profile {
	case "batch", "infer", "train":
	default:
		log.Fatalf("-profile must be batch, infer, or train (got %q)", *profile)
	}
	thinkingMode, err := llmautoscaler.ParseThinkingMode(*thinking)
	if err != nil {
		log.Fatal(err)
	}
	client := llmautoscaler.NewClient(llmautoscaler.ClientConfig{Endpoint: *modelEndpoint, Model: *model, MaxTokens: *maxTokens,
		HTTPClient: newHTTPClient(max(*decisionTimeout, *thinkingTimeout))})
	logWriter := io.Writer(nil)
	if *out != "" {
		if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
			log.Fatal(err)
		}
		f, err := os.OpenFile(*out, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			log.Fatal(err)
		}
		defer f.Close()
		logWriter = f
	}
	cfg := llmautoscaler.AgentConfig{App: *app, Profile: *profile, DecisionTimeout: *decisionTimeout, MinDecisionInterval: *minInterval,
		IdleExit: *idleExit, StartupTimeout: *startupTimeout, WindowHistory: *windowHistory, DecisionHistory: *decisionHistory,
		MaxTokens: *maxTokens, MaxPromptChars: *maxPromptChars, Log: logWriter,
		Thinking: thinkingMode, ThinkingBudget: *thinkingBudget, ThinkingTimeout: *thinkingTimeout, LogWindows: *logWindows, LogThinking: *logThinking}

	if *preflight {
		if err := llmautoscaler.RunAgentPreflight(context.Background(), cfg, client); err != nil {
			log.Fatalf("preflight %s: %v", *profile, err)
		}
		return
	}
	if *app == "" {
		log.Fatal("-app is required")
	}
	if *eaEndpoint == "" {
		*eaEndpoint = fmt.Sprintf("http://%s:8080/managed-plan", *app)
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	store := llmautoscaler.NewTelemetryStore(4 * *windowHistory)
	go func() {
		if err := llmautoscaler.ServeOTLP(ctx, *otlpListen, &llmautoscaler.OTLPReceiver{App: *app, Store: store}); err != nil {
			log.Fatalf("otlp receiver: %v", err)
		}
	}()
	agent := llmautoscaler.NewOTelAgent(cfg, store, client, llmautoscaler.HTTPPlanPoster{Endpoint: *eaEndpoint})
	log.Printf("[llm-agent] profile=%s app=%s otlp=%s plans=%s model=%s", *profile, *app, *otlpListen, *eaEndpoint, *modelEndpoint)
	if err := agent.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

func newHTTPClient(decisionTimeout time.Duration) *http.Client {
	return &http.Client{Timeout: decisionTimeout + time.Second}
}

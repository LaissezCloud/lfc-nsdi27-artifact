// Command llm-train-app runs the unchanged train simulator with its market policy
// delegated to a telemetry-driven LLM sidecar (see policyadapter.RunLLMApp).
package main

import "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/autoscaling-fwks/policyadapter"

func main() { policyadapter.RunLLMApp("train", "llm-train-app") }

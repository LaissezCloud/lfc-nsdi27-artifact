package fsms

import (
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

func clusterWithNodes(nodes ...string) Cluster {
	c := Cluster{nodes: make(map[string]NodeInfo, len(nodes))}
	for _, node := range nodes {
		c.nodes[node] = NodeInfo{}
	}
	return c
}

func TestBatchReconfigBlocksProductiveThroughputButKeepsCommittedCapacity(t *testing.T) {
	s := NewBatchSLOSimulator(1, false)
	s.cluster = clusterWithNodes("H100_0001")
	if got := s.Committed_work_per_time(); got != 1.0 {
		t.Fatalf("Committed_work_per_time() = %.3f, want 1.000", got)
	}
	if !s.reconfig.start("H100_0001", 2, "test") {
		t.Fatal("expected reconfig to start")
	}
	if got := s.Current_work_per_time(); got != 0.0 {
		t.Fatalf("Current_work_per_time() = %.3f, want 0.000 while reconfiguring", got)
	}
	if got := s.Committed_work_per_time(); got != 1.0 {
		t.Fatalf("Committed_work_per_time() changed to %.3f during reconfig", got)
	}
	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatal("expected reconfiguring batch node to be pricing-protected")
	}
}

func TestInferReconfigBlocksProductiveThroughputButKeepsCommittedCapacity(t *testing.T) {
	s := NewLLMInferSimulator(1, false)
	s.cluster = clusterWithNodes("H100_0001")
	// The H100 rate is LLMInfer_per_interval_utility (13.05 units/tick).
	want := LLMInfer_per_interval_utility["H100"]
	if got := s.Committed_work_per_time(); got != want {
		t.Fatalf("Committed_work_per_time() = %.3f, want %.3f", got, want)
	}
	if !s.reconfig.start("H100_0001", 2, "test") {
		t.Fatal("expected reconfig to start")
	}
	if got := s.Current_work_per_time(); got != 0.0 {
		t.Fatalf("Current_work_per_time() = %.3f, want 0.000 while reconfiguring", got)
	}
	if got := s.Committed_work_per_time(); got != want {
		t.Fatalf("Committed_work_per_time() changed to %.3f during reconfig", got)
	}
	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatal("expected reconfiguring infer node to be pricing-protected")
	}
}

func TestFTTrainActiveEpochNodeLossResetsProgressAndRequestsReplan(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.State = FTTrainStateRunning
	s.cluster = clusterWithNodes("H100_0001")
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.workPepo = 10.0
	s.work2do = 7.0
	s.totalWork = 13.0
	s.epochProgress = 3.0
	s.checkpointDue = false
	s.epochRestartRequested = false

	s.handleActiveEpochNodeLoss("H100_0001")

	if _, ok := s.deployedNodes["H100_0001"]; ok {
		t.Fatal("lost active node still present in deployed set")
	}
	if got := s.totalWork; got != 10.0 {
		t.Fatalf("totalWork = %.3f, want 10.000 after discarding in-flight epoch work", got)
	}
	if got := s.epochProgress; got != 0.0 {
		t.Fatalf("epochProgress = %.3f, want 0.000 after active epoch loss", got)
	}
	if got := s.work2do; got != 10.0 {
		t.Fatalf("work2do = %.3f, want reset to full epoch workload 10.000", got)
	}
	if !s.epochRestartRequested {
		t.Fatal("expected epochRestartRequested to be set")
	}
	if !s.checkpointDue {
		t.Fatal("expected checkpointDue to be set")
	}
}

func TestFTTrainLossOutsideDeployedSetDoesNotRestartEpoch(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.State = FTTrainStateRunning
	s.cluster = clusterWithNodes("H100_0001", "H100_0002")
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	s.pendingIntegration = map[string]struct{}{"H100_0002": {}}
	s.workPepo = 10.0
	s.work2do = 6.0
	s.totalWork = 14.0
	s.epochProgress = 4.0
	s.checkpointDue = false
	s.epochRestartRequested = false

	s.handleActiveEpochNodeLoss("H100_0002")

	if got := s.totalWork; got != 14.0 {
		t.Fatalf("totalWork = %.3f, want unchanged 14.000", got)
	}
	if got := s.epochProgress; got != 4.0 {
		t.Fatalf("epochProgress = %.3f, want unchanged 4.000", got)
	}
	if got := s.work2do; got != 6.0 {
		t.Fatalf("work2do = %.3f, want unchanged 6.000", got)
	}
	if s.epochRestartRequested {
		t.Fatal("did not expect epochRestartRequested for non-deployed node loss")
	}
	if s.checkpointDue {
		t.Fatal("did not expect checkpointDue for non-deployed node loss")
	}
}

func TestFTTrainReconfigBlocksProductiveThroughputButRetainsCommittedCapacity(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = clusterWithNodes("H100_0001")
	if got := s.Committed_work_per_time(); got != 1.0 {
		t.Fatalf("Committed_work_per_time() = %.3f, want 1.000", got)
	}
	if !s.reconfig.start("H100_0001", 2, "test") {
		t.Fatal("expected reconfig to start")
	}
	if got := s.Current_work_per_time(); got != 0.0 {
		t.Fatalf("Current_work_per_time() = %.3f, want 0.000 while reconfiguring", got)
	}
	if got := s.Committed_work_per_time(); got != 1.0 {
		t.Fatalf("Committed_work_per_time() changed to %.3f during reconfig", got)
	}
	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatal("expected reconfiguring train node to be pricing-protected")
	}
}

func TestFTTrainReconfigKeepsDeployedNodesProductive(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = clusterWithNodes("H100_0001", "H100_0002")
	s.deployedNodes = map[string]struct{}{"H100_0001": {}}
	if !s.reconfig.start("H100_0002", 2, "test") {
		t.Fatal("expected reconfig to start")
	}

	if got := s.Current_work_per_time(); got != 1.0 {
		t.Fatalf("Current_work_per_time() = %.3f, want deployed throughput 1.000", got)
	}
	// two nodes, data-parallel efficiency 1/(1+0.05)
	near(t, "Committed_work_per_time", s.Committed_work_per_time(), 2.0*dataParallelEfficiency(2))
}

// A node must become productive when its OWN reconfiguration completes, even
// while another grow is still outstanding.
func TestFTTrainPromotesNodeWhenItsOwnReconfigCompletes(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = clusterWithNodes("H100_0001", "H100_0002")
	if !s.reconfig.start("H100_0001", 1, "test") {
		t.Fatal("expected reconfig to start for H100_0001")
	}
	if !s.reconfig.start("H100_0002", 5, "test") {
		t.Fatal("expected reconfig to start for H100_0002")
	}

	ended := s.reconfig.tick("completed")
	if len(ended) != 1 || ended[0] != "H100_0001" {
		t.Fatalf("tick() ended = %v, want exactly [H100_0001]", ended)
	}
	for _, m := range ended {
		s.deployedNodes[m] = struct{}{}
	}

	if _, ok := s.deployedNodes["H100_0001"]; !ok {
		t.Fatal("H100_0001 should be deployed once its own reconfig completed")
	}
	if _, ok := s.deployedNodes["H100_0002"]; ok {
		t.Fatal("H100_0002 is still reconfiguring and must not be deployed")
	}
	if !s.reconfig.hasActive() {
		t.Fatal("H100_0002 reconfiguration should still be active")
	}
	if got := s.Current_work_per_time(); got != 1.0 {
		t.Fatalf("Current_work_per_time() = %.3f, want 1.000 from the promoted node", got)
	}
}

func TestFTTrainProtectsDeployedNodeDuringEpochRestart(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.State = FTTrainStateRunning
	s.cluster = clusterWithNodes("A100_0002")
	s.deployedNodes = map[string]struct{}{"A100_0002": {}}
	s.epochRestartRequested = true
	s.checkpointDue = true

	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "A100_0002"}) {
		t.Fatal("expected deployed recovery node to be pricing-protected during epoch restart")
	}
}

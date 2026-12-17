package fsms

import "testing"

// LFC_RECONFIG_RUNTIME_SCALE=0 (reconfig_cost's s = 0 point): a zero cost
// means the node is productive at once.
func TestTrainZeroReconfigCostDeploysAtOnce(t *testing.T) {
	s := newTrainForTest()
	s.runtimeReconfigScale = 0
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}, "H100_0002": {}})
	s.deployedNodes = map[string]struct{}{}

	// Running: the node waits for the checkpoint, then integrates.
	s.startTrainReconfig("H100_0001", "node_added")
	s.activatePendingIntegrations("checkpoint")
	if _, ok := s.deployedNodes["H100_0001"]; !ok || len(s.pendingIntegration) != 0 || s.reconfig.hasActive() {
		t.Fatalf("zero cost at the checkpoint: want H100_0001 deployed, got deployed %v pending %v", s.deployedNodes, s.pendingIntegration)
	}
	// Not running (first node, or between epochs): integrates on arrival.
	if !s.integrateNode("H100_0002", "node_added") {
		t.Fatalf("zero cost on arrival: integrateNode refused")
	}
	if _, ok := s.deployedNodes["H100_0002"]; !ok {
		t.Fatalf("zero cost on arrival: want H100_0002 deployed, got %v", s.deployedNodes)
	}
	if s.Committed_work_per_time() <= 0 {
		t.Fatalf("zero cost: deployed nodes must train, committed %.3f", s.Committed_work_per_time())
	}
}

// With a positive cost the node still reconfigures for its scaled cold start.
func TestTrainPositiveReconfigCostStillWaits(t *testing.T) {
	s := newTrainForTest()
	s.runtimeReconfigScale = 1
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{"H100_0001": {}})
	s.deployedNodes = map[string]struct{}{}
	if !s.integrateNode("H100_0001", "node_added") {
		t.Fatalf("integrateNode refused a positive duration")
	}
	if _, ok := s.deployedNodes["H100_0001"]; ok || !s.reconfig.contains("H100_0001") {
		t.Fatalf("positive cost: want H100_0001 reconfiguring, not deployed")
	}
}

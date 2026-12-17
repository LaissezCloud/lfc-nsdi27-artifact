package controlplane

import (
	"context"
	"testing"
)

type fixedAutoscaler struct{}

func (fixedAutoscaler) Identity() ComponentIdentity {
	return ComponentIdentity{Name: "fixed", Version: "1"}
}

func (fixedAutoscaler) Decide(_ context.Context, observation Observation) (ScalingDecision, error) {
	return ScalingDecision{
		DecisionID:          "decision-1",
		ObservationSequence: observation.Workload.Sequence,
		Targets: []ResourceTarget{{
			Selector: ResourceSelector{Type: "H100"},
			Count:    2,
		}},
	}, nil
}

var _ Autoscaler = fixedAutoscaler{}

func TestValidateDecision(t *testing.T) {
	observation := Observation{Workload: WorkloadSnapshot{Sequence: 7}}
	decision, err := (fixedAutoscaler{}).Decide(context.Background(), observation)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateDecision(observation, decision); err != nil {
		t.Fatalf("valid decision rejected: %v", err)
	}
	decision.ObservationSequence = 6
	if err := ValidateDecision(observation, decision); err == nil {
		t.Fatal("stale decision accepted")
	}
}

func TestValidateDecisionRejectsDuplicateAbsoluteTarget(t *testing.T) {
	observation := Observation{Workload: WorkloadSnapshot{Sequence: 1}}
	decision := ScalingDecision{
		DecisionID:          "decision-1",
		ObservationSequence: 1,
		Targets: []ResourceTarget{
			{Selector: ResourceSelector{Type: "H100"}, Count: 1},
			{Selector: ResourceSelector{Type: "H100"}, Count: 2},
		},
	}
	if err := ValidateDecision(observation, decision); err == nil {
		t.Fatal("duplicate target accepted")
	}
}

func TestResourceSelectorKeyIncludesArbitraryTopology(t *testing.T) {
	first := ResourceSelector{Type: "H100", Topology: map[string]string{
		"availability_zone": "a", "fabric": "nvlink",
	}}
	same := ResourceSelector{Type: "H100", Topology: map[string]string{
		"fabric": "nvlink", "availability_zone": "a",
	}}
	different := ResourceSelector{Type: "H100", Topology: map[string]string{
		"availability_zone": "b", "fabric": "nvlink",
	}}
	if first.Key() != same.Key() {
		t.Fatal("selector key depends on map iteration order")
	}
	if first.Key() == different.Key() {
		t.Fatal("selector key ignored an arbitrary topology dimension")
	}
}

func TestResourceRequestsAreIdempotentByContract(t *testing.T) {
	request := ResourceRequest{Selector: ResourceSelector{Type: "H100"}, Count: 1}
	if err := ValidateResourceRequest(request); err == nil {
		t.Fatal("request without idempotency key accepted")
	}
	request.IdempotencyKey = "candidate.unit.sequence.grow.H100"
	if err := ValidateResourceRequest(request); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
}

func TestReadyMeansPhysicallyReady(t *testing.T) {
	operation := ResourceOperation{OperationID: "op-1", State: OperationReady}
	if err := ValidateResourceOperation(operation); err == nil {
		t.Fatal("ready operation without resources accepted")
	}
	operation.Resources = []Resource{{ID: "node-1", Type: "H100", Ready: true}}
	if err := ValidateResourceOperation(operation); err != nil {
		t.Fatalf("valid ready operation rejected: %v", err)
	}
}

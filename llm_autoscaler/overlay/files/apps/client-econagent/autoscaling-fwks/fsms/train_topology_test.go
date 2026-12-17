package fsms

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
	"go.opentelemetry.io/otel"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

func trainClusterWithInfo(nodes map[string]NodeInfo) Cluster {
	return Cluster{nodes: cloneNodeMap(nodes)}
}

func TestTrainTopologyMultiplierHierarchy(t *testing.T) {
	if got := trainLocalityMultiplier(trainLocalityAnywhere); got != 1.0 {
		t.Fatalf("Anywhere multiplier = %.1f, want 1.0", got)
	}
	if got := trainLocalityMultiplier(trainLocalityScaleOut); got != 1.2 {
		t.Fatalf("ScaleOut multiplier = %.1f, want 1.2", got)
	}
	if got := trainLocalityMultiplier(trainLocalityScaleUp); got != 1.5 {
		t.Fatalf("ScaleUp multiplier = %.1f, want 1.5", got)
	}
	if got := trainLocalityMultiplier(trainLocalitySameSocket); got != 1.6 {
		t.Fatalf("SameSocket multiplier = %.1f, want 1.6", got)
	}
	if got := trainLocalityMultiplier(trainLocalitySameNUMA); got != 2.0 {
		t.Fatalf("SameNUMA multiplier = %.1f, want 2.0", got)
	}
}

func TestTrainTopologyAwareThroughput(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.topologyAware = true
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
		"H100_0002": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}, "H100_0002": {}}

	if got := s.deployedWorkPerTime(); got != 4.0 {
		t.Fatalf("deployedWorkPerTime() = %.3f, want 4.000 with SameNUMA pair", got)
	}
	if got := s.Committed_work_per_time(); got != 4.0 {
		t.Fatalf("Committed_work_per_time() = %.3f, want 4.000 with SameNUMA pair", got)
	}
	if got := s.checkpointProgressWorkPerTime(); got != 4.0 {
		t.Fatalf("checkpointProgressWorkPerTime() = %.3f, want 4.000 with SameNUMA pair", got)
	}
}

func TestTrainTopologyDisabledFallsBackToBaseThroughput(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.topologyAware = false
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
		"H100_0002": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	s.deployedNodes = map[string]struct{}{"H100_0001": {}, "H100_0002": {}}

	if got := s.deployedWorkPerTime(); got != 2.0 {
		t.Fatalf("deployedWorkPerTime() = %.3f, want 2.000 when topology is disabled", got)
	}
	if got := s.Committed_work_per_time(); got != 2.0 {
		t.Fatalf("Committed_work_per_time() = %.3f, want 2.000 when topology is disabled", got)
	}
}

func TestTrainDesiredNodesStayPricingProtected(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
		"A100_0001": {ScaleOutID: 2, ScaleUpID: 2, SocketID: 2, NumaID: 2},
	})
	s.setDesiredTypeCounts([]string{"H100", "A100"})

	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "H100_0001"}) {
		t.Fatal("expected desired H100 node to remain pricing-protected")
	}
	if !s.NodePricingProtected(EA.NodeSpec{NodeType: "A100_0001"}) {
		t.Fatal("expected desired A100 node to remain pricing-protected")
	}
}

func TestTrainMarginalUtilityChangesWithLocality(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.topologyAware = true
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})

	baseAnywhere, growAnywhere := s.Profiled_marginal_util_tput(EA.NodeSpec{
		NodeType: "H100",
		Locality: trainLocalityAnywhere,
	}, "GROW")
	baseNUMA, growNUMA := s.Profiled_marginal_util_tput(EA.NodeSpec{
		NodeType: "H100",
		Locality: trainLocalitySameNUMA,
		RelTo:    "H100_0001",
	}, "GROW")

	if baseAnywhere != 1.0 || baseNUMA != 1.0 {
		t.Fatalf("base throughput mismatch: anywhere=%.3f sameNUMA=%.3f", baseAnywhere, baseNUMA)
	}
	if growAnywhere != 2.0 {
		t.Fatalf("anywhere grow throughput = %.3f, want 2.000", growAnywhere)
	}
	if growNUMA != 4.0 {
		t.Fatalf("sameNUMA grow throughput = %.3f, want 4.000", growNUMA)
	}
}

func TestTrainSelectGrowSpecPrefersStrongestLocality(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.topologyAware = true
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	s.work2do = 10.0
	s.budget = 100.0

	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("failed to read request body: %v", err)
		}
		var payload OrderBooksRequestItem
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}
		if payload.Locality == "" && payload.RelTo != "" {
			t.Fatalf("unexpected empty locality with relTo=%s", payload.RelTo)
		}
		respBody, err := json.Marshal(EA.OrderBook{BestBid: 1.0, BestAsk: 1.0})
		if err != nil {
			t.Fatalf("failed to encode stub response: %v", err)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(string(respBody))),
		}, nil
	})}

	s.eaapi = &EAClient{
		BaseURL:             "http://stubbed-ea",
		PASSTHROUGH_BaseURL: "http://stubbed-ea",
		HTTP:                client,
	}
	EA.Tracer = otel.Tracer("train-topology-test")

	spec, err := s.selectGrowSpec(context.Background(), "H100")
	if err != nil {
		t.Fatalf("selectGrowSpec() returned error: %v", err)
	}
	if spec.Locality != trainLocalitySameNUMA {
		t.Fatalf("selectGrowSpec() locality = %s, want %s", spec.Locality, trainLocalitySameNUMA)
	}
	if spec.RelTo != "H100_0001" {
		t.Fatalf("selectGrowSpec() relTo = %s, want H100_0001", spec.RelTo)
	}
}

func TestTrainSelectGrowSpecFallsBackWhenInnerLocalityHasNoSupply(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.topologyAware = true
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"A100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	s.work2do = 10.0
	s.budget = 100.0

	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("failed to read request body: %v", err)
		}
		var payload OrderBooksRequestItem
		if err := json.Unmarshal(body, &payload); err != nil {
			t.Fatalf("failed to decode request: %v", err)
		}

		book := EA.OrderBook{}
		if payload.Locality == trainLocalityAnywhere {
			book = EA.OrderBook{BestBid: 1.0, BestAsk: 1.0}
		}

		respBody, err := json.Marshal(book)
		if err != nil {
			t.Fatalf("failed to encode stub response: %v", err)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(string(respBody))),
		}, nil
	})}

	s.eaapi = &EAClient{
		BaseURL:             "http://stubbed-ea",
		PASSTHROUGH_BaseURL: "http://stubbed-ea",
		HTTP:                client,
	}
	EA.Tracer = otel.Tracer("train-topology-test")

	spec, err := s.selectGrowSpec(context.Background(), "A100")
	if err != nil {
		t.Fatalf("selectGrowSpec() returned error: %v", err)
	}
	if spec.Locality != trainLocalityAnywhere {
		t.Fatalf("selectGrowSpec() locality = %s, want %s when inner books have no supply", spec.Locality, trainLocalityAnywhere)
	}
	if spec.RelTo != "" {
		t.Fatalf("selectGrowSpec() relTo = %s, want empty relTo for Anywhere fallback", spec.RelTo)
	}
}

func TestTrainAdjustDoesNotShrinkWhileGrowOutstanding(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	s.grow_blk = 1
	s.shrk_blk = false

	changed := s.adjust_till_targClust(context.Background(), []string{})
	if !changed {
		t.Fatal("expected adjust_till_targClust to report pending work while grow is outstanding")
	}
	if s.shrk_blk {
		t.Fatal("expected shrink to remain blocked while grow orders are outstanding")
	}
	if _, ok := s.cluster.nodes["H100_0001"]; !ok {
		t.Fatal("expected currently held node to be preserved while grow is outstanding")
	}
}

func TestTrainAdjustDoesNotMutateTargetClusterSlice(t *testing.T) {
	s := NewFTTrainSimulator(1)
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{
		"H100_0001": {ScaleOutID: 1, ScaleUpID: 1, SocketID: 1, NumaID: 1},
	})
	s.grow_blk = 1

	target := []string{"H100", "A100"}
	want := append([]string(nil), target...)
	s.adjust_till_targClust(context.Background(), target)

	if !reflect.DeepEqual(target, want) {
		t.Fatalf("target cluster mutated: got %v want %v", target, want)
	}
}

package fsms

import (
	"testing"

	EA "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/client-econagent/ea"
)

// overspentWithoutNode is a training tenant at tick 150:
// the epoch overspent its budget, the node was lost, the epoch restarted
// with its full work, and most of the run budget is left.
func overspentWithoutNode() *FTTrainSimulator {
	s := newTrainForTest()
	s.cluster = trainClusterWithInfo(map[string]NodeInfo{})
	s.deployedNodes = map[string]struct{}{}
	s.Tick = 150
	s.epochs = 17
	s.work2do = s.workPepo
	s.budget = -13.11
	s.ledger.spent = 211
	return s
}

func TestTrainRunValueAfterOverspentEpochWithoutNode(t *testing.T) {
	s := overspentWithoutNode()
	if old := budgetValuePerWork(s.sloPenalty, s.missPenaltyCoeff, s.budget, s.work2do); old != 0 {
		t.Fatalf("test premise: the epoch value is 0, got %.3f", old)
	}
	want := (s.runBudget() - 211) / s.runRemainingWork()
	near(t, "value per work", s.Value_per_work(), want)
	n := EA.NodeSpec{NodeType: "H100", Locality: "Anywhere"}
	if u := s.Useful_rate(n, "GROW"); u <= 0 {
		t.Fatalf("test premise: a node is useful, got %.3f", u)
	}
	if p := s.CalcNodePrice(n, EA.OrderBook{}, "GROW"); p <= bidFloor {
		t.Fatalf("GROW bid %.3f, want above the floor %.2f", p, bidFloor)
	}
}

func TestTrainEpochValueAboveRunValueUnchanged(t *testing.T) {
	s := newTrainForTest()
	s.Tick = 90
	s.work2do = 2 // end of the epoch: epoch budget over little work
	epoch := budgetValuePerWork(s.sloPenalty, s.missPenaltyCoeff, s.budget, s.work2do)
	run := (s.runBudget() - s.ledger.spent) / s.runRemainingWork()
	if epoch <= run {
		t.Fatalf("test premise: epoch value %.3f above run value %.3f", epoch, run)
	}
	near(t, "value per work", s.Value_per_work(), epoch)
}

func TestTrainRunValueZeroOnceRunBudgetSpent(t *testing.T) {
	s := overspentWithoutNode()
	s.ledger.spent = s.runBudget()
	near(t, "value per work, run budget spent", s.Value_per_work(), 0)
	s.ledger.spent = s.runBudget() + 5
	near(t, "value per work, run budget overspent", s.Value_per_work(), 0)
	s = overspentWithoutNode()
	s.epochs, s.epochProgress = 0, 0
	if w := s.runRemainingWork(); w != 0 {
		t.Fatalf("test premise: no run work left, got %.3f", w)
	}
	near(t, "value per work, no run work left", s.Value_per_work(), 0)
}

// The posted-price arms (FCFS) price from PostedInputs (cmd/train-app
// postedInputs: Useful_rate, NodePricingProtected, RunBudgetLeft, RunHoldTicks)
// and the static arms from Static_limit; none of them reads Value_per_work.
// They are the same whether the epoch value is 0 or not.
func TestTrainPostedAndStaticInputsIgnoreValuePerWork(t *testing.T) {
	a, b := overspentWithoutNode(), overspentWithoutNode()
	b.budget = 10 * b.budgPepo // epoch value above the run value
	if a.Value_per_work() == b.Value_per_work() {
		t.Fatalf("test premise: different values per work")
	}
	for _, typ := range []string{"H100", "A100"} {
		n := EA.NodeSpec{NodeType: typ, Locality: "Anywhere"}
		for _, gs := range []string{"GROW", "SHRINK"} {
			if a.Useful_rate(n, gs) != b.Useful_rate(n, gs) || a.NodePricingProtected(n) != b.NodePricingProtected(n) {
				t.Fatalf("%s %s: posted inputs depend on the value per work", typ, gs)
			}
		}
		if a.RunBudgetLeft() != b.RunBudgetLeft() || a.RunHoldTicks(n) != b.RunHoldTicks(n) || a.Static_limit(n) != b.Static_limit(n) {
			t.Fatalf("%s: posted/static inputs depend on the value per work", typ)
		}
	}
}

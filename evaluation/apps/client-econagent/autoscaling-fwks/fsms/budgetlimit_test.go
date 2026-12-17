package fsms

import (
	"fmt"
	"testing"
)

// rentSeries is the per-tick charge a tenant holding `nodes` nodes sees: a
// fixed posted price (FCFS arms), or a rent that climbs every tick (LFC, the
// best bid by others rising).
func rentSeries(kind string, nodes float64) func(tick int) float64 {
	switch kind {
	case "fixed":
		return func(int) float64 { return nodes * 1.43 }
	case "rising":
		return func(t int) float64 { return nodes * (0.5 + 0.05*float64(t)) }
	}
	panic(kind)
}

// tenantUnderTest drives one tenant type's real per-tick charge (payTick).
type tenantUnderTest struct {
	limit   float64
	pay     func(spend float64) (running bool) // charge one tick; still running afterwards?
	spent   func() float64                     // what the tenant reports as total_spend
	setTick func(int)
}

func budgetTenants() map[string]tenantUnderTest {
	unsetAll("BATCH_APP_BUDGET", "INFER_APP_BUDGET", "TRAIN_APP_BUDGET")
	b := NewBatchSLOSimulator(1, false)
	b.State = BatchSLOStateRunning
	i := NewLLMInferSimulator(1, false)
	i.State = LLMInferStateRunning
	tr := NewFTTrainSimulator(1)
	tr.State = FTTrainStateRunning
	return map[string]tenantUnderTest{
		"batch": {
			limit: b.initialBudget,
			pay: func(x float64) bool {
				_, next := b.payTick(x, b.State)
				b.State = next
				return next == BatchSLOStateRunning
			},
			spent:   func() float64 { return b.initialBudget - b.budget },
			setTick: func(t int) { b.Tick = t },
		},
		"infer": {
			limit: i.initialBudget,
			pay: func(x float64) bool {
				i.State = i.payTick(x, i.State)
				return i.State == LLMInferStateRunning
			},
			spent:   func() float64 { return i.totalSpend },
			setTick: func(t int) { i.Tick = t },
		},
		"train": {
			limit: tr.runBudget(),
			pay: func(x float64) bool {
				tr.State = tr.payTick(x, tr.State)
				return tr.State == FTTrainStateRunning
			},
			spent:   func() float64 { return tr.totalSpend },
			setTick: func(t int) { tr.Tick = t },
		},
	}
}

// Every tenant type, under a fixed price and under a rising rent: spend never
// exceeds the budget by more than the charge of the tick in which it runs out;
// the tenant leaves Running (where work is credited) in that same tick; and
// nothing is charged after it.
func TestSpendNeverExceedsBudgetByMoreThanOneTick(t *testing.T) {
	for _, kind := range []string{"fixed", "rising"} {
		for name, tu := range budgetTenants() {
			t.Run(fmt.Sprintf("%s/%s", name, kind), func(t *testing.T) {
				rent := rentSeries(kind, 2)
				// Train's run budget is 20 epochs' worth; train alone is checked
				// against that, not its per-epoch valuation budget.
				exhaustedAt, last := -1, 0.0
				for tick := 1; tick <= 100000; tick++ {
					tu.setTick(tick)
					charge := rent(tick)
					running := tu.pay(charge)
					if exhaustedAt < 0 && !running {
						exhaustedAt, last = tick, charge
						continue
					}
					if exhaustedAt >= 0 {
						if running {
							t.Fatalf("tick %d: running again after the budget ran out at tick %d", tick, exhaustedAt)
						}
						if tick > exhaustedAt+50 {
							break
						}
					}
				}
				if exhaustedAt < 0 {
					t.Fatalf("budget %.1f never ran out", tu.limit)
				}
				got := tu.spent()
				if got < tu.limit || got > tu.limit+last+1e-9 {
					t.Fatalf("spent %.3f: want within [%.3f, %.3f] (budget + the tick it ran out, %.3f)", got, tu.limit, tu.limit+last, last)
				}
			})
		}
	}
}

// Draining ticks after bankruptcy are not charged.
func TestBatchNotChargedWhileDrainingAfterBankruptcy(t *testing.T) {
	unsetAll("BATCH_APP_BUDGET")
	b := NewBatchSLOSimulator(1, false)
	b.State = BatchSLOStateRunning
	b.ledger.spent = b.initialBudget - 3.0 // 3 left of 892
	b.budget = 3.0
	paid, next := b.payTick(6.4, b.State) // two H100 at ~3.2
	if paid != 6.4 || next != BatchSLOStateDone {
		t.Fatalf("tick that runs out: paid %.2f next %v; want 6.4, Done", paid, next)
	}
	b.State = next
	for k := 0; k < 10; k++ { // Done, then Bankrupt while the release drains
		if paid, _ := b.payTick(6.4, BatchSLOStateBankrupt); paid != 0 {
			t.Fatalf("drain tick %d charged %.2f", k, paid)
		}
	}
	if over := (b.initialBudget - b.budget) - b.initialBudget; over > 6.4+1e-9 {
		t.Fatalf("over budget by %.2f, more than one tick", over)
	}
}

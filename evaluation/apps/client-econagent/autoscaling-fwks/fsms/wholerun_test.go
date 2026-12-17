package fsms

import "testing"

// Infer's score covers its whole run: windows after an early stop are missed,
// and no windows at all scores 0. A run that reaches the horizon is unchanged.
func TestInferWholeRunRate(t *testing.T) {
	near(t, "full run unchanged", inferWholeRunRate(745, 45, 0), 700.0/745.0)
	near(t, "stopped halfway, all served windows met", inferWholeRunRate(372, 0, 373), 372.0/745.0)
	near(t, "no windows", inferWholeRunRate(0, 0, 0), 0)
	near(t, "stopped before the first window", inferWholeRunRate(0, 0, 750), 0)
}

func TestLedgerCountsUnpaidDrainNodeTicks(t *testing.T) {
	var l spendLedger
	l.noteDrain(1, 2)
	l.charge(5, 10, 1, "t")
	l.noteDrain(2, 2)
	l.charge(6, 10, 2, "t") // runs out in tick 2 (paid in full)
	if !l.exhausted || l.exhaustedTick != 2 {
		t.Fatalf("ledger %+v", l)
	}
	l.noteDrain(3, 2) // drain: 2 nodes still held, unpaid
	l.charge(6, 10, 3, "t")
	l.noteDrain(4, 1)
	l.noteDrain(5, 0)
	if l.unpaidNodeTicks != 3 {
		t.Fatalf("unpaid node-ticks = %d, want 3", l.unpaidNodeTicks)
	}
	d := l.budgetDetails(map[string]any{})
	if d["bankrupt"] != true || d["budget_exhausted_tick"] != 2 || d["unpaid_node_ticks"] != 3 {
		t.Fatalf("details %v", d)
	}
	var ok spendLedger
	ok.noteDrain(9, 4)
	if d := ok.budgetDetails(map[string]any{}); d["unpaid_node_ticks"] != 0 || d["bankrupt"] != false {
		t.Fatalf("solvent tenant details %v", d)
	}
}

// A refusal that leaves another request waiting is followed on the next tick
// by a re-check (the waiting request must not hold back the refused type for
// the whole 40-tick timeout); without a refusal only the timeout triggers it.
func TestGrowReconcileAfterRefusal(t *testing.T) {
	if due, _, _ := growReconcileDue(1, 100, 100, 100); due {
		t.Fatal("re-check in the same tick as the refusal")
	}
	if due, _, after := growReconcileDue(1, 101, 100, 100); !due || !after {
		t.Fatal("no re-check on the tick after a refusal with a request waiting")
	}
	if due, _, _ := growReconcileDue(1, 120, 100, -1); due {
		t.Fatal("re-check before the timeout without a refusal")
	}
	if due, timedOut, _ := growReconcileDue(1, 100+pendingGrowTimeoutTicks+1, 100, -1); !due || !timedOut {
		t.Fatal("no re-check after the timeout")
	}
	if due, _, _ := growReconcileDue(0, 101, 100, 100); due {
		t.Fatal("re-check with nothing pending")
	}
}

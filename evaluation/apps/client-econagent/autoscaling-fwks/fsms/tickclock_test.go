package fsms

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// fakeTime drives a tickClock without real sleeping.
type fakeTime struct{ t time.Time }

func (f *fakeTime) now() time.Time        { return f.t }
func (f *fakeTime) sleep(d time.Duration) { f.t = f.t.Add(d) }
func (f *fakeTime) work(d time.Duration)  { f.t = f.t.Add(d) }
func newFakeClock(origin time.Time, period time.Duration, ft *fakeTime) *tickClock {
	c := newTickClock(origin, period)
	c.now, c.sleep = ft.now, ft.sleep
	return c
}

// Two tenants whose per-tick work differs must still be at the same tick at
// the same wall time.
func TestTickClockWorkDoesNotStretchTicks(t *testing.T) {
	origin := time.Unix(1000, 0)
	period := 100 * time.Millisecond
	fast, slow := &fakeTime{origin}, &fakeTime{origin}
	cf, cs := newFakeClock(origin, period, fast), newFakeClock(origin, period, slow)
	for i := 0; i < 750; i++ {
		fast.work(5 * time.Millisecond)
		cf.wait()
		slow.work(60 * time.Millisecond)
		cs.wait()
	}
	want := origin.Add(750 * period)
	if !fast.t.Equal(want) || !slow.t.Equal(want) {
		t.Fatalf("after 750 ticks: fast=%v slow=%v, want both %v", fast.t.Sub(origin), slow.t.Sub(origin), want.Sub(origin))
	}
}

// A tick that overruns is caught up by the next ones (no drift).
func TestTickClockCatchesUpAfterOverrun(t *testing.T) {
	origin := time.Unix(1000, 0)
	period := 100 * time.Millisecond
	ft := &fakeTime{origin}
	c := newFakeClock(origin, period, ft)
	ft.work(350 * time.Millisecond) // one slow tick (e.g. a 3 s drain sleep)
	if late := c.wait(); late != 250*time.Millisecond {
		t.Fatalf("late = %v, want 250ms", late)
	}
	for i := 0; i < 9; i++ {
		ft.work(1 * time.Millisecond)
		c.wait()
	}
	if want := origin.Add(10 * period); !ft.t.Equal(want) {
		t.Fatalf("after 10 ticks at %v, want %v", ft.t.Sub(origin), want.Sub(origin))
	}
}

func TestSimTickPeriodDefaultIs100ms(t *testing.T) {
	t.Setenv(simTickPeriodEnv, "")
	if got := simTickPeriod(); got != 100*time.Millisecond {
		t.Fatalf("simTickPeriod() = %v, want 100ms", got)
	}
	t.Setenv(simTickPeriodEnv, "250")
	if got := simTickPeriod(); got != 250*time.Millisecond {
		t.Fatalf("simTickPeriod() = %v, want 250ms", got)
	}
}

func TestBarrierReleaseTimeUsesPlausibleMtime(t *testing.T) {
	now := time.Unix(2000, 0)
	if got := barrierReleaseTime(now.Add(-40*time.Millisecond), now); !got.Equal(now.Add(-40 * time.Millisecond)) {
		t.Fatalf("recent mtime not used: %v", got)
	}
	if got := barrierReleaseTime(now.Add(time.Second), now); !got.Equal(now) {
		t.Fatalf("future mtime used: %v", got)
	}
	if got := barrierReleaseTime(now.Add(-time.Minute), now); !got.Equal(now) {
		t.Fatalf("stale mtime used: %v", got)
	}
}

// Two tenants released by the same marker get the same tick origin, whatever
// moment each one noticed the marker.
func TestWorkloadStartOriginIsSharedBarrierTime(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "start")
	t.Setenv(simulationStartBarrierEnv, marker)
	t.Setenv("OTEL_SERVICE_NAME", "infer-app_1")
	if err := os.WriteFile(marker, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	fi, _ := os.Stat(marker)
	time.Sleep(30 * time.Millisecond)
	a, ok := waitForWorkloadStartAt(context.Background(), 0)
	if !ok {
		t.Fatal("start failed")
	}
	time.Sleep(30 * time.Millisecond)
	b, ok := waitForWorkloadStartAt(context.Background(), 0)
	if !ok {
		t.Fatal("start failed")
	}
	if !a.Equal(fi.ModTime()) || !b.Equal(fi.ModTime()) {
		t.Fatalf("origins %v and %v, want barrier mtime %v", a, b, fi.ModTime())
	}
	c, _ := waitForWorkloadStartAt(context.Background(), 200*time.Millisecond)
	if !c.Equal(fi.ModTime().Add(200 * time.Millisecond)) {
		t.Fatalf("delayed origin %v, want mtime+200ms", c)
	}
}

// Pending grows are cut to what the EA still holds: lost or refused requests
// are released, waiting ones keep their place.
func TestReleasePendingGrows(t *testing.T) {
	cases := []struct{ pending, open, want int }{{2, 0, 0}, {2, 1, 1}, {1, 3, 1}, {0, 0, 0}, {2, -1, 0}}
	for _, c := range cases {
		if got := releasePendingGrows(c.pending, c.open); got != c.want {
			t.Fatalf("releasePendingGrows(%d,%d) = %d, want %d", c.pending, c.open, got, c.want)
		}
	}
}

func TestPlanHoldTicks(t *testing.T) {
	for _, c := range []struct {
		work, rate  float64
		limit, want int
	}{{100, 10, 500, 10}, {100, 3, 500, 34}, {100, 0, 50, 50}, {1e6, 1, 50, 50}, {0, 5, 50, 1}, {5, 1, 0, 1}} {
		if got := planHoldTicks(c.work, c.rate, c.limit); got != c.want {
			t.Fatalf("planHoldTicks(%v,%v,%v)=%d want %d", c.work, c.rate, c.limit, got, c.want)
		}
	}
}

func TestTypesToRequestKeepsWaitingRequests(t *testing.T) {
	got := typesToRequest([]string{"A100", "H100"}, map[string]int{"H100": 1})
	if len(got) != 1 || got[0] != "A100" {
		t.Fatalf("got %v, want [A100] (the waiting H100 request is kept, not re-made)", got)
	}
	if got := typesToRequest([]string{"H100", "H100"}, map[string]int{"H100_0001": 1}); len(got) != 1 {
		t.Fatalf("exact-node open order must cover one H100: %v", got)
	}
	if got := typesToRequest([]string{"A100"}, map[string]int{"A100": 2}); len(got) != 0 {
		t.Fatalf("nothing to request: %v", got)
	}
}

func TestInferGrowOrderIsFixed(t *testing.T) {
	for i := 0; i < 50; i++ {
		o := inferGrowOrder()
		if len(o) < 2 || o[0] != "A100" || o[1] != "H100" {
			t.Fatalf("order %v, want A100 then H100 every time", o)
		}
	}
}

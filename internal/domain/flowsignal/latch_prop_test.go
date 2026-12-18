package flowsignal

import (
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var propT0 = time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)

// latchHarness feeds a PathLatches random observations at advancing times and checks each signal
// kind against an independent latch model: raise on the rising edge, silent while held, re-raise
// only once the reassert interval has elapsed, clear (and stay quiet) when the condition ends.
type latchHarness struct {
	latches *PathLatches
	policy  Policy
	now     time.Time
	on      [kindCount]bool
	raised  [kindCount]time.Time
}

func (h *latchHarness) observe(t *rapid.T) {
	h.now = h.now.Add(time.Duration(rapid.IntRange(0, 90).Draw(t, "dt")) * time.Second)
	o := Observation{
		BacklogBreached:  rapid.Bool().Draw(t, "backlog"),
		ThrottleUpstream: rapid.Bool().Draw(t, "throttle"),
		ReassignLabor:    rapid.Bool().Draw(t, "labor"),
	}
	events := h.latches.Observe(o, h.now, h.policy)
	if got := h.latches.SampledAt(); !got.Equal(h.now) {
		t.Fatalf("SampledAt = %v, want %v", got, h.now)
	}
	wantEvents := 0
	for _, k := range Kinds() {
		want := o.on(k)
		raise := want && (!h.on[k] || (h.policy.Reassert() > 0 && !h.now.Before(h.raised[k].Add(h.policy.Reassert()))))
		if raise {
			wantEvents++
			h.raised[k] = h.now
		}
		h.on[k] = want
		l := h.latches.Latch(k)
		if l.Active() != want || (want && !l.RaisedAt().Equal(h.raised[k])) {
			t.Fatalf("%v latch active=%v raisedAt=%v, model on=%v raisedAt=%v", k, l.Active(), l.RaisedAt(), want, h.raised[k])
		}
	}
	if len(events) != wantEvents {
		t.Fatalf("Observe raised %d events, model %d (obs %+v)", len(events), wantEvents, o)
	}
}

func (h *latchHarness) due(t *rapid.T) {
	probe := h.now.Add(time.Duration(rapid.IntRange(0, 120).Draw(t, "probe")) * time.Second)
	want := !probe.Before(h.latches.SampledAt().Add(h.policy.MinGap()))
	if got := h.latches.Due(probe, h.policy); got != want {
		t.Fatalf("Due(%v) = %v, want %v (sampled %v, gap %v)", probe, got, want, h.latches.SampledAt(), h.policy.MinGap())
	}
}

// TestLatchesModelProp: see latchHarness.
func TestLatchesModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pid, _ := shared.NewPathId("pick-a")
		interval := time.Duration(rapid.IntRange(0, 60).Draw(t, "interval")) * time.Second
		reassert := time.Duration(rapid.IntRange(-10, 300).Draw(t, "reassert")) * time.Second
		h := &latchHarness{latches: NewPathLatches(pid), policy: NewPolicy(interval, reassert), now: propT0}
		if !h.latches.Due(propT0, h.policy) {
			t.Fatal("a path never sampled must be due")
		}
		t.Repeat(map[string]func(*rapid.T){"observe": h.observe, "due": h.due})
	})
}

// TestPolicyClampsProp: the policy never reports a negative gap or reassert interval.
func TestPolicyClampsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		interval := time.Duration(rapid.Int64Range(-1e12, 1e12).Draw(t, "interval"))
		reassert := time.Duration(rapid.Int64Range(-1e12, 1e12).Draw(t, "reassert"))
		p := NewPolicy(interval, reassert)
		if p.MinGap() < 0 || p.Reassert() < 0 || (interval > 0 && p.MinGap() != interval/2) || (reassert > 0 && p.Reassert() != reassert) {
			t.Fatalf("NewPolicy(%v, %v) = gap %v reassert %v", interval, reassert, p.MinGap(), p.Reassert())
		}
	})
}

// TestRestorePathLatchesProp: restoring ignores latches of unknown kinds and keeps the known ones.
func TestRestorePathLatchesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pid, _ := shared.NewPathId("pick-a")
		in := map[Kind]Latch{}
		for range rapid.IntRange(0, 6).Draw(t, "n") {
			k := Kind(rapid.IntRange(-2, 5).Draw(t, "kind"))
			in[k] = ActiveSince(propT0.Add(time.Duration(k) * time.Minute))
		}
		p := RestorePathLatches(pid, propT0, in)
		for k, l := range in {
			got := p.Latch(k)
			if k.valid() && got != l || !k.valid() && got.Active() {
				t.Fatalf("kind %d: restored %+v from %+v", k, got, l)
			}
		}
	})
}

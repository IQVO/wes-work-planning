package flowsignal

import (
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var propT0 = time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)

const propPath = "pick-a"

// latchHarness feeds a PathLatches random observations at advancing times and checks each signal
// kind against an independent latch model: raise on the rising edge, silent while held, re-raise
// only once the reassert interval has elapsed, clear (and stay quiet) when the condition ends.
type latchHarness struct {
	latches *PathLatches
	policy  Policy
	now     time.Time
	on      [kindCount]bool
	raised  [kindCount]time.Time
	last    []string
	// sampled/sampledAt/gap are the model's sampling clock (gap = interval/2).
	sampled   bool
	sampledAt time.Time
	gap       time.Duration
	// reassert is the drawn window; <= 0 means rising edge only.
	reassert time.Duration
}

func (h *latchHarness) observe(t *rapid.T) {
	h.now = h.now.Add(time.Duration(rapid.IntRange(0, 90).Draw(t, "dt")) * time.Second)
	o := Observation{
		BacklogBreached:  rapid.Bool().Draw(t, "backlog"),
		ThrottleUpstream: rapid.Bool().Draw(t, "throttle"),
		ReassignLabor:    rapid.Bool().Draw(t, "labor"),
	}
	events := h.latches.Observe(o, h.now, h.policy)
	h.sampled, h.sampledAt = true, h.now
	if got := h.latches.SampledAt(); !got.Equal(h.now) {
		t.Fatalf("SampledAt = %v, want %v", got, h.now)
	}
	var wantEvents []string
	for _, k := range Kinds() {
		want := o.on(k)
		raise := want && (!h.on[k] || (h.reassert > 0 && h.now.Sub(h.raised[k]) >= h.reassert))
		h.label(k, want, raise)
		if raise {
			wantEvents = append(wantEvents, k.String())
			h.raised[k] = h.now
		}
		h.on[k] = want
		l := h.latches.Latch(k)
		if l.Active() != want || (want && !l.RaisedAt().Equal(h.raised[k])) || (!want && !l.RaisedAt().IsZero()) {
			t.Fatalf("%v latch active=%v raisedAt=%v, model on=%v raisedAt=%v", k, l.Active(), l.RaisedAt(), want, h.raised[k])
		}
	}
	if len(events) != len(wantEvents) {
		t.Fatalf("Observe raised %d events, model %v (obs %+v)", len(events), wantEvents, o)
	}
	h.checkEvents(t, events, wantEvents)
}

// checkEvents compares each raised event with the model's type (in Kinds() order), path and time.
func (h *latchHarness) checkEvents(t *rapid.T, events []shared.DomainEvent, wantEvents []string) {
	for i, e := range events {
		if e.EventName() != wantEvents[i] || !e.OccurredAt().Equal(h.now) || eventPath(e) != propPath {
			t.Fatalf("event %d = %s at %v on %q, model %s at %v on %q", i, e.EventName(), e.OccurredAt(), eventPath(e), wantEvents[i], h.now, propPath)
		}
	}
}

// label records which edge the model predicts for k, for the coverage test.
func (h *latchHarness) label(k Kind, on, raise bool) {
	switch {
	case raise && h.on[k]:
		h.last = append(h.last, "reasserted")
	case raise:
		h.last = append(h.last, "raised")
	case on:
		h.last = append(h.last, "held")
	case h.on[k]:
		h.last = append(h.last, "cleared")
	}
}

// eventPath reads the path id off the three event types a latch raises.
func eventPath(e shared.DomainEvent) string {
	switch ev := e.(type) {
	case shared.BacklogThresholdBreached:
		return ev.PathId.String()
	case shared.PathThrottled:
		return ev.PathId.String()
	case shared.LaborReassignmentFlagged:
		return ev.PathId.String()
	default:
		return "unexpected " + e.EventName()
	}
}

// restore replaces the latches by what a repository rebuilds from the getters (plus junk
// latches of unknown kinds, which must be ignored): the model must not notice.
func (h *latchHarness) restore(t *rapid.T) {
	in := map[Kind]Latch{Kind(-1): ActiveSince(propT0), Kind(kindCount): ActiveSince(propT0)}
	for _, k := range Kinds() {
		in[k] = h.latches.Latch(k)
	}
	h.latches = RestorePathLatches(h.latches.PathId(), h.latches.SampledAt(), in)
	h.last = append(h.last, "restored")
}

func (h *latchHarness) check(t *rapid.T) {
	if h.latches.PathId().String() != propPath {
		t.Fatalf("PathId = %q", h.latches.PathId())
	}
	for _, k := range []Kind{Kind(-1), Kind(kindCount), Kind(7)} {
		if l := h.latches.Latch(k); l.Active() || !l.RaisedAt().IsZero() || k.String() != "Unknown" {
			t.Fatalf("unknown kind %d: latch %+v, name %q", k, l, k.String())
		}
	}
	for _, k := range Kinds() {
		if h.latches.Latch(k).Active() != h.on[k] {
			t.Fatalf("%v active=%v, model %v", k, h.latches.Latch(k).Active(), h.on[k])
		}
	}
}

func (h *latchHarness) states() []string {
	out := h.last
	h.last = nil
	return out
}

func (h *latchHarness) due(t *rapid.T) {
	probe := h.now.Add(time.Duration(rapid.IntRange(0, 120).Draw(t, "probe")) * time.Second)
	want := !h.sampled || probe.Sub(h.sampledAt) >= h.gap
	if got := h.latches.Due(probe, h.policy); got != want {
		t.Fatalf("Due(%v) = %v, want %v (sampled %v at %v, gap %v)", probe, got, want, h.sampled, h.sampledAt, h.gap)
	}
}

// TestLatchesModelProp: see latchHarness. Every raised event has the model's type, order, path
// and time; a cleared latch carries no raise time; a repository round trip (RestorePathLatches
// from the getters, unknown kinds ignored) changes nothing the model can see.
func TestLatchesModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runLatchesModel(t, nil) })
}

// TestLatchesModelPropCoverage: every action ran and the model saw a rising edge, a held
// signal, a reassert and a clear.
func TestLatchesModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runLatchesModel(t, cov) })
	cov.require(t, "raised", "held", "reasserted", "cleared", "restored")
}

func runLatchesModel(t *rapid.T, cov *modelCoverage) {
	pid, _ := shared.NewPathId(propPath)
	interval := time.Duration(rapid.IntRange(0, 60).Draw(t, "interval")) * time.Second
	reassert := time.Duration(rapid.IntRange(-10, 300).Draw(t, "reassert")) * time.Second
	h := &latchHarness{latches: NewPathLatches(pid), policy: NewPolicy(interval, reassert), now: propT0, gap: interval / 2, reassert: reassert}
	if !h.latches.Due(propT0, h.policy) {
		t.Fatal("a path never sampled must be due")
	}
	cov.repeat(t, map[string]func(*rapid.T){"observe": h.observe, "due": h.due, "restore": h.restore}, h.check, h.states)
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

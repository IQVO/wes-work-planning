package flowsignal_test

import (
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var t0 = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

func pathA(t *testing.T) shared.PathId {
	t.Helper()
	id, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func names(events []shared.DomainEvent) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, e.EventName())
	}
	return out
}

func sameNames(t *testing.T, got []shared.DomainEvent, want ...string) {
	t.Helper()
	g := names(got)
	if len(g) != len(want) {
		t.Fatalf("events = %v, want %v", g, want)
	}
	for i := range want {
		if g[i] != want[i] {
			t.Fatalf("events = %v, want %v", g, want)
		}
	}
}

func TestKindString(t *testing.T) {
	cases := map[flowsignal.Kind]string{
		flowsignal.BacklogBreached:   "BacklogThresholdBreached",
		flowsignal.UpstreamThrottled: "PathThrottled",
		flowsignal.LaborReassignment: "LaborReassignmentFlagged",
		flowsignal.Kind(99):          "Unknown",
	}
	for k, want := range cases {
		if got := k.String(); got != want {
			t.Fatalf("%d.String() = %q, want %q", int(k), got, want)
		}
	}
	if got := flowsignal.Kinds(); len(got) != 3 || got[0] != flowsignal.BacklogBreached || got[1] != flowsignal.UpstreamThrottled || got[2] != flowsignal.LaborReassignment {
		t.Fatalf("Kinds() = %v", got)
	}
}

func TestNewPolicy_NegativeReassertMeansNever(t *testing.T) {
	if got := flowsignal.NewPolicy(time.Minute, -time.Second).Reassert(); got != 0 {
		t.Fatalf("Reassert = %v, want 0", got)
	}
	if got := flowsignal.NewPolicy(time.Minute, time.Second).Reassert(); got != time.Second {
		t.Fatalf("Reassert = %v, want 1s", got)
	}
	if got := flowsignal.NewPolicy(-time.Minute, 0).MinGap(); got != 0 {
		t.Fatalf("MinGap = %v, want 0 for a negative interval", got)
	}
	if got := flowsignal.NewPolicy(time.Minute, 0).MinGap(); got != 30*time.Second {
		t.Fatalf("MinGap = %v, want half the interval", got)
	}
}

// A rising edge raises once; a sustained condition raises nothing more.
func TestObserve_RisingEdgeRaisesOnceThenStaysQuiet(t *testing.T) {
	p := flowsignal.NewPathLatches(pathA(t))
	policy := flowsignal.NewPolicy(30*time.Second, 0)

	sameNames(t, p.Observe(flowsignal.Observation{BacklogBreached: true, ThrottleUpstream: true}, t0, policy),
		"BacklogThresholdBreached", "PathThrottled")
	for i := 1; i <= 10; i++ {
		sameNames(t, p.Observe(flowsignal.Observation{BacklogBreached: true, ThrottleUpstream: true}, t0.Add(time.Duration(i)*time.Hour), policy))
	}
	if !p.Latch(flowsignal.BacklogBreached).Active() || !p.Latch(flowsignal.BacklogBreached).RaisedAt().Equal(t0) {
		t.Fatalf("latch = %+v, want active since t0", p.Latch(flowsignal.BacklogBreached))
	}
	if p.Latch(flowsignal.LaborReassignment).Active() {
		t.Fatal("labor latch must stay inactive")
	}
}

// A cleared condition re-arms the latch, so the next breach raises again.
func TestObserve_ClearRearms(t *testing.T) {
	p := flowsignal.NewPathLatches(pathA(t))
	policy := flowsignal.NewPolicy(30*time.Second, 0)
	sameNames(t, p.Observe(flowsignal.Observation{ReassignLabor: true}, t0, policy), "LaborReassignmentFlagged")
	sameNames(t, p.Observe(flowsignal.Observation{}, t0.Add(time.Minute), policy))
	if p.Latch(flowsignal.LaborReassignment).Active() {
		t.Fatal("a cleared condition must clear its latch")
	}
	if !p.Latch(flowsignal.LaborReassignment).RaisedAt().IsZero() {
		t.Fatal("a cleared latch has no raise time")
	}
	sameNames(t, p.Observe(flowsignal.Observation{ReassignLabor: true}, t0.Add(2*time.Minute), policy), "LaborReassignmentFlagged")
}

// With a reassert window, a sustained condition raises again exactly when the
// window has elapsed since the last raise, not before.
func TestObserve_ReassertAfterWindow(t *testing.T) {
	p := flowsignal.NewPathLatches(pathA(t))
	policy := flowsignal.NewPolicy(30*time.Second, 15*time.Minute)
	on := flowsignal.Observation{BacklogBreached: true}
	sameNames(t, p.Observe(on, t0, policy), "BacklogThresholdBreached")
	sameNames(t, p.Observe(on, t0.Add(15*time.Minute-time.Nanosecond), policy))
	sameNames(t, p.Observe(on, t0.Add(15*time.Minute), policy), "BacklogThresholdBreached")
	if !p.Latch(flowsignal.BacklogBreached).RaisedAt().Equal(t0.Add(15 * time.Minute)) {
		t.Fatalf("reassert must restart the window, raisedAt = %v", p.Latch(flowsignal.BacklogBreached).RaisedAt())
	}
	sameNames(t, p.Observe(on, t0.Add(29*time.Minute), policy))
}

// The raised events carry the path and the observation time.
func TestObserve_EventsCarryPathAndTime(t *testing.T) {
	id := pathA(t)
	p := flowsignal.NewPathLatches(id)
	events := p.Observe(flowsignal.Observation{BacklogBreached: true, ThrottleUpstream: true, ReassignLabor: true}, t0, flowsignal.NewPolicy(time.Second, 0))
	sameNames(t, events, "BacklogThresholdBreached", "PathThrottled", "LaborReassignmentFlagged")
	b, ok := events[0].(shared.BacklogThresholdBreached)
	if !ok || b.PathId != id || !b.OccurredAt().Equal(t0) {
		t.Fatalf("event 0 = %#v", events[0])
	}
	th, ok := events[1].(shared.PathThrottled)
	if !ok || th.PathId != id || !th.OccurredAt().Equal(t0) {
		t.Fatalf("event 1 = %#v", events[1])
	}
	l, ok := events[2].(shared.LaborReassignmentFlagged)
	if !ok || l.PathId != id || !l.OccurredAt().Equal(t0) {
		t.Fatalf("event 2 = %#v", events[2])
	}
	if !p.SampledAt().Equal(t0) || p.PathId() != id {
		t.Fatalf("SampledAt = %v, PathId = %v", p.SampledAt(), p.PathId())
	}
}

// Due: never sampled is due; otherwise due once MinGap has elapsed (inclusive).
func TestDue(t *testing.T) {
	policy := flowsignal.NewPolicy(time.Minute, 0) // MinGap 30s
	fresh := flowsignal.NewPathLatches(pathA(t))
	if !fresh.Due(t0, policy) {
		t.Fatal("a never-sampled path is due")
	}
	p := flowsignal.RestorePathLatches(pathA(t), t0, nil)
	if p.Due(t0.Add(30*time.Second-time.Nanosecond), policy) {
		t.Fatal("not due before MinGap")
	}
	if !p.Due(t0.Add(30*time.Second), policy) {
		t.Fatal("due exactly at MinGap")
	}
}

// Restored latches keep their state, so a sustained breach seen by another
// replica after a restart does not raise again.
func TestRestorePathLatches(t *testing.T) {
	restored := flowsignal.RestorePathLatches(pathA(t), t0, map[flowsignal.Kind]flowsignal.Latch{
		flowsignal.UpstreamThrottled: flowsignal.ActiveSince(t0.Add(-time.Hour)),
		flowsignal.Kind(42):          flowsignal.ActiveSince(t0),
	})
	if !restored.Latch(flowsignal.UpstreamThrottled).Active() {
		t.Fatal("restored latch lost")
	}
	edge := flowsignal.RestorePathLatches(pathA(t), t0, map[flowsignal.Kind]flowsignal.Latch{
		flowsignal.Kind(3): flowsignal.ActiveSince(t0),
	})
	if edge.Latch(flowsignal.Kind(3)).Active() {
		t.Fatal("Kind(3) is one past the last kind and has no latch")
	}
	if restored.Latch(flowsignal.Kind(42)).Active() || restored.Latch(flowsignal.Kind(-1)).Active() {
		t.Fatal("an unknown kind has no latch")
	}
	sameNames(t, restored.Observe(flowsignal.Observation{ThrottleUpstream: true}, t0.Add(time.Minute), flowsignal.NewPolicy(time.Minute, 0)))
	if flowsignal.Inactive().Active() {
		t.Fatal("Inactive() must be inactive")
	}
}

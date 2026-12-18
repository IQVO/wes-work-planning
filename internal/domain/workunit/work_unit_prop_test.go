package workunit

import (
	"errors"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var propNow = time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)

// unitHarness fires Release/Complete/Cancel/Unblock at a work unit and checks the lifecycle
// matrix: the exact error for each (state, command), a refused command changing nothing, and the
// timestamps set once, by the transition that earned them.
type unitHarness struct {
	unit  *WorkUnit
	state State
	times map[State]time.Time
	tick  int
}

func (h *unitHarness) at() time.Time {
	h.tick++
	return propNow.Add(time.Duration(h.tick) * time.Minute)
}

func (h *unitHarness) release(t *rapid.T) {
	at := h.at()
	var want error
	switch h.state {
	case Cancelled:
		want = ErrCancelled
	case Pending:
		h.state, h.times[Released] = Released, at
	default:
		want = ErrAlreadyReleased
	}
	if err := h.unit.Release(at); !errors.Is(err, want) {
		t.Fatalf("Release in %v: got %v, want %v", h.state, err, want)
	}
}

func (h *unitHarness) complete(t *rapid.T) {
	at := h.at()
	var want error
	switch h.state {
	case Completed:
		want = ErrAlreadyCompleted
	case Cancelled:
		want = ErrCancelled
	case Pending:
		want = ErrNotReleased
	default:
		h.state, h.times[Completed] = Completed, at
	}
	if err := h.unit.Complete(at); !errors.Is(err, want) {
		t.Fatalf("Complete in %v: got %v, want %v", h.state, err, want)
	}
}

func (h *unitHarness) cancel(t *rapid.T) {
	at := h.at()
	var want error
	switch h.state {
	case Cancelled:
		want = ErrCancelled
	case Pending:
		h.state, h.times[Cancelled] = Cancelled, at
	default:
		want = ErrAlreadyReleased
	}
	if err := h.unit.Cancel(at); !errors.Is(err, want) {
		t.Fatalf("Cancel in %v: got %v, want %v", h.state, err, want)
	}
}

func (h *unitHarness) unblock(*rapid.T) { h.unit.Unblock() }

func timeIs(got *time.Time, want time.Time, ok bool) bool {
	if !ok {
		return got == nil
	}
	return got != nil && got.Equal(want)
}

func (h *unitHarness) check(t *rapid.T) {
	if h.unit.State() != h.state {
		t.Fatalf("state %v, model %v", h.unit.State(), h.state)
	}
	r, rok := h.times[Released]
	c, cok := h.times[Completed]
	x, xok := h.times[Cancelled]
	if !timeIs(h.unit.ReleasedAt(), r, rok) || !timeIs(h.unit.CompletedAt(), c, cok) || !timeIs(h.unit.CancelledAt(), x, xok) {
		t.Fatalf("timestamps released=%v completed=%v cancelled=%v, model %v", h.unit.ReleasedAt(), h.unit.CompletedAt(), h.unit.CancelledAt(), h.times)
	}
	if cok && xok {
		t.Fatal("a unit cannot be both completed and cancelled")
	}
	if h.unit.IsBlocked() {
		t.Fatalf("a unit created without a blocker reports blocked by %q", h.unit.BlockedBy())
	}
}

// TestWorkUnitLifecycleModelProp: any command sequence follows Pending -> Released -> Completed
// (Pending -> Cancelled), with the model's exact errors and timestamps.
func TestWorkUnitLifecycleModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		pid, err := shared.NewPathId("pick-a")
		if err != nil {
			t.Fatal(err)
		}
		u, err := NewWorkUnit("wu-1", pid, shared.NewCPT(propNow), "ref")
		if err != nil {
			t.Fatal(err)
		}
		h := &unitHarness{unit: u, state: Pending, times: map[State]time.Time{}}
		t.Repeat(map[string]func(*rapid.T){
			"release": h.release, "complete": h.complete, "cancel": h.cancel, "unblock": h.unblock, "": h.check,
		})
	})
}

// TestRehydrateRoundTripProp: rehydrating a snapshot of a unit's lifecycle gives a unit that
// refuses and accepts exactly what the original would.
func TestRehydrateRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		state := rapid.SampledFrom([]State{Pending, Released, Completed, Cancelled}).Draw(t, "state")
		pid, _ := shared.NewPathId("pick-a")
		w := Rehydrate(Snapshot{ID: "wu", PathId: pid, CPT: shared.NewCPT(propNow), Reference: "r", State: state})
		if w.State() != state || w.Id() != "wu" || w.Reference() != "r" {
			t.Fatalf("Rehydrate lost its fields: %v %q %q", w.State(), w.Id(), w.Reference())
		}
		releaseErr := w.Release(propNow)
		if (releaseErr == nil) != (state == Pending) {
			t.Fatalf("Release on a rehydrated %v unit: %v", state, releaseErr)
		}
	})
}

// TestParseStateRoundTripProp: every state's name parses back to it; any other string is refused.
func TestParseStateRoundTripProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		for _, s := range []State{Pending, Released, Completed, Cancelled} {
			if got, err := ParseState(s.String()); err != nil || got != s {
				t.Fatalf("ParseState(%q) = %v, %v", s.String(), got, err)
			}
		}
		s := rapid.String().Draw(t, "s")
		_, err := ParseState(s)
		known := s == "Pending" || s == "Released" || s == "Completed" || s == "Cancelled"
		if known != (err == nil) {
			t.Fatalf("ParseState(%q) error = %v", s, err)
		}
		k, kerr := ParseWorkKind(s)
		if kerr == nil && k.String() != s {
			t.Fatalf("ParseWorkKind(%q) = %q", s, k)
		}
		if kind, err := ParseWorkKind(WorkKind(s).String()); err == nil && kind != WorkKind(s) {
			t.Fatalf("ParseWorkKind changed %q to %q", s, kind)
		}
	})
}

// TestValidateLineNoProp: exactly 0..MaxLineNo is accepted.
func TestValidateLineNoProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.OneOf(rapid.IntRange(-5, 5), rapid.IntRange(MaxLineNo-5, MaxLineNo+5), rapid.Int()).Draw(t, "n")
		if err := ValidateLineNo(n); (err == nil) != (n >= 0 && n <= MaxLineNo) {
			t.Fatalf("ValidateLineNo(%d) = %v", n, err)
		}
	})
}

// TestRelocationMoveNormalisationProp: an accepted move has trimmed fields, the shape its kind
// requires, and never moves a slot onto itself; a refused one reports ErrInvalidRelocationMove or
// ErrUnknownRelocationKind.
func TestRelocationMoveNormalisationProp(t *testing.T) {
	slot := rapid.SampledFrom([]string{"", " ", "A1", " A1 ", "B2"})
	rapid.Check(t, func(t *rapid.T) {
		kind := rapid.SampledFrom([]string{"Relocate", "Assign", "Vacate", " Assign ", "assign", ""}).Draw(t, "kind")
		plan := rapid.SampledFrom([]string{"", " ", "p1", " p1 "}).Draw(t, "plan")
		seq := rapid.IntRange(-2, 3).Draw(t, "seq")
		from, to := slot.Draw(t, "from"), slot.Draw(t, "to")
		m, err := NewRelocationMove(plan, seq, kind, from, to)
		if err != nil {
			if !errors.Is(err, ErrInvalidRelocationMove) && !errors.Is(err, ErrUnknownRelocationKind) {
				t.Fatalf("unclassified error %v", err)
			}
			return
		}
		if m.PlanId == "" || m.PlanId != strings.TrimSpace(m.PlanId) || m.MoveSeq < 0 {
			t.Fatalf("accepted a bad header: %+v", m)
		}
		if m.FromSlot != strings.TrimSpace(m.FromSlot) || m.ToSlot != strings.TrimSpace(m.ToSlot) {
			t.Fatalf("slots not trimmed: %+v", m)
		}
		if (m.Kind != RelocationKindAssign && m.FromSlot == "") || (m.Kind != RelocationKindVacate && m.ToSlot == "") || (m.FromSlot != "" && m.FromSlot == m.ToSlot) {
			t.Fatalf("accepted a move whose shape its kind forbids: %+v", m)
		}
	})
}

// TestReplenishmentMoveProp: an accepted move has a trimmed request id within the limit, distinct
// bins, a positive quantity and a known priority; ReplenishmentWorkUnitId is injective in the id.
func TestReplenishmentMoveProp(t *testing.T) {
	name := rapid.SampledFrom([]string{"", " ", "x", " x ", "y"})
	rapid.Check(t, func(t *rapid.T) {
		req := rapid.OneOf(name, rapid.StringN(MaxReplenishmentRequestIdLen-1, MaxReplenishmentRequestIdLen+3, -1)).Draw(t, "req")
		prio := rapid.SampledFrom([]string{"NORMAL", "URGENT", "normal", "", " URGENT "}).Draw(t, "prio")
		qty := rapid.IntRange(-1, 3).Draw(t, "qty")
		m, err := NewReplenishmentMove(req, name.Draw(t, "sku"), name.Draw(t, "from"), name.Draw(t, "to"), qty, prio)
		if err != nil {
			return
		}
		if m.RequestId == "" || len(m.RequestId) > MaxReplenishmentRequestIdLen || m.SKU == "" || m.FromBin == "" || m.ToBin == "" || m.FromBin == m.ToBin || m.Quantity < 1 {
			t.Fatalf("accepted an invalid move: %+v", m)
		}
		if m.Priority != ReplenishmentPriorityNormal && m.Priority != ReplenishmentPriorityUrgent {
			t.Fatalf("accepted unknown priority %q", m.Priority)
		}
		other := rapid.String().Draw(t, "other")
		if (ReplenishmentWorkUnitId(m.RequestId) == ReplenishmentWorkUnitId(other)) != (m.RequestId == other) {
			t.Fatalf("ReplenishmentWorkUnitId is not injective for %q and %q", m.RequestId, other)
		}
	})
}

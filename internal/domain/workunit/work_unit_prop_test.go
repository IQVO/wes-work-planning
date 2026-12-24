package workunit

import (
	"errors"
	"fmt"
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
	unit      *WorkUnit
	state     State
	times     map[State]time.Time
	tick      int
	blockedBy string
	sku       string
	lineNo    int
	siteId    string
}

func (h *unitHarness) at() time.Time {
	h.tick++
	return propNow.Add(time.Duration(h.tick) * time.Minute)
}

// lifecycleModel is the transition table the aggregate must follow: for each state and
// command, the documented refusal, or nil and the state the command leads to.
var lifecycleModel = map[State]map[string]struct {
	err  error
	next State
}{
	Pending:   {"Release": {nil, Released}, "Complete": {ErrNotReleased, Pending}, "Cancel": {nil, Cancelled}},
	Released:  {"Release": {ErrAlreadyReleased, Released}, "Complete": {nil, Completed}, "Cancel": {ErrAlreadyReleased, Released}},
	Completed: {"Release": {ErrAlreadyReleased, Completed}, "Complete": {ErrAlreadyCompleted, Completed}, "Cancel": {ErrAlreadyReleased, Completed}},
	Cancelled: {"Release": {ErrCancelled, Cancelled}, "Complete": {ErrCancelled, Cancelled}, "Cancel": {ErrCancelled, Cancelled}},
}

// transitions are the three lifecycle commands of a WorkUnit.
var transitions = map[string]func(*WorkUnit, time.Time) error{
	"Release":  (*WorkUnit).Release,
	"Complete": (*WorkUnit).Complete,
	"Cancel":   (*WorkUnit).Cancel,
}

func (h *unitHarness) fire(t *rapid.T, cmd string) {
	at := h.at()
	want := lifecycleModel[h.state][cmd]
	if err := transitions[cmd](h.unit, at); !errors.Is(err, want.err) || (want.err == nil && err != nil) {
		t.Fatalf("%s in %v: got %v, want %v", cmd, h.state, err, want.err)
	}
	if want.err == nil {
		h.state, h.times[want.next] = want.next, at
	}
}

func (h *unitHarness) release(t *rapid.T)  { h.fire(t, "Release") }
func (h *unitHarness) complete(t *rapid.T) { h.fire(t, "Complete") }
func (h *unitHarness) cancel(t *rapid.T)   { h.fire(t, "Cancel") }

// unblock is legal in every state (the waited-on unit completed): it only clears the wait.
func (h *unitHarness) unblock(*rapid.T) {
	h.unit.Unblock()
	h.blockedBy = ""
}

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
	if cok && !rok {
		t.Fatal("a unit completed without a release time")
	}
	h.checkAttributes(t)
	h.checkRehydrate(t)
}

// checkAttributes: the blocker follows the model and the construction attributes never change.
func (h *unitHarness) checkAttributes(t *rapid.T) {
	if h.unit.IsBlocked() != (h.blockedBy != "") || h.unit.BlockedBy() != h.blockedBy {
		t.Fatalf("blocked=%v by %q, model %q", h.unit.IsBlocked(), h.unit.BlockedBy(), h.blockedBy)
	}
	if h.unit.Id() != "wu-1" || h.unit.Reference() != "ref" || h.unit.SKU() != h.sku || h.unit.LineNo() != h.lineNo || h.unit.SiteId() != h.siteId {
		t.Fatalf("a transition changed an attribute: id=%q ref=%q sku=%q line=%d site=%q", h.unit.Id(), h.unit.Reference(), h.unit.SKU(), h.unit.LineNo(), h.unit.SiteId())
	}
}

// snapshotOf is what a repository persists, read through the getters only.
func snapshotOf(w *WorkUnit) Snapshot {
	s := Snapshot{
		ID: w.Id(), PathId: w.PathId(), CPT: w.CPT(), Reference: w.Reference(), SKU: w.SKU(), GiftWrap: w.GiftWrap(),
		TransferRef: w.TransferRef(), WorkKind: w.WorkKind(), SiteId: w.SiteId(), Quantity: w.Quantity(), LineNo: w.LineNo(),
		BlockedBy: w.BlockedBy(), State: w.State(), ReleasedAt: w.ReleasedAt(), CompletedAt: w.CompletedAt(), CancelledAt: w.CancelledAt(),
	}
	if m, ok := w.Relocation(); ok {
		s.Relocation = &m
	}
	if m, ok := w.Replenishment(); ok {
		s.Replenish = &m
	}
	if p, ok := w.Pick(); ok {
		s.Pick = &p
	}
	if b, ok := w.CaseBreak(); ok {
		s.CaseBreak = &b
	}
	return s
}

func fmtTime(at *time.Time) string {
	if at == nil {
		return "nil"
	}
	return at.Format(time.RFC3339Nano)
}

// unitView renders every getter, dereferencing pointers so two equal units print equal.
func unitView(w *WorkUnit) string {
	s := snapshotOf(w)
	return fmt.Sprintf("%s|%s|%v|%s|%s|%v|%s|%s|%s|%d|%d|%s|%v|%v|%s|%s|%s|%v|%v|%v|%v",
		s.ID, s.PathId, s.CPT.Time(), s.Reference, s.SKU, s.GiftWrap, s.TransferRef, s.WorkKind, s.SiteId, s.Quantity, s.LineNo,
		s.BlockedBy, w.IsBlocked(), s.State, fmtTime(s.ReleasedAt), fmtTime(s.CompletedAt), fmtTime(s.CancelledAt),
		s.Relocation != nil, s.Replenish != nil, s.Pick != nil, s.CaseBreak != nil)
}

// checkRehydrate: Rehydrate(snapshot of the unit) shows the same view, and a rehydrated copy
// accepts and refuses each next transition exactly as the lifecycle model says.
func (h *unitHarness) checkRehydrate(t *rapid.T) {
	cp := Rehydrate(snapshotOf(h.unit))
	if got, want := unitView(cp), unitView(h.unit); got != want {
		t.Fatalf("rehydrated unit\n%s\nwant\n%s", got, want)
	}
	at := propNow.Add(time.Hour)
	for cmd, try := range transitions {
		want := lifecycleModel[h.state][cmd]
		w := Rehydrate(snapshotOf(h.unit))
		if err := try(w, at); !errors.Is(err, want.err) || (want.err == nil && err != nil) || w.State() != want.next {
			t.Fatalf("%s on a rehydrated %v unit: %v -> %v, model %v -> %v", cmd, h.state, err, w.State(), want.err, want.next)
		}
	}
}

func (h *unitHarness) states() []string {
	out := []string{h.state.String()}
	if h.blockedBy != "" {
		out = append(out, "blocked")
	}
	return out
}

func newUnitHarness(t *rapid.T) *unitHarness {
	pid, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	h := &unitHarness{
		state:     Pending,
		times:     map[State]time.Time{},
		blockedBy: rapid.SampledFrom([]string{"", "", "wu-0"}).Draw(t, "blockedBy"),
		sku:       rapid.SampledFrom([]string{"", "SKU-1"}).Draw(t, "sku"),
		lineNo:    rapid.SampledFrom([]int{0, 1, MaxLineNo}).Draw(t, "lineNo"),
		siteId:    rapid.SampledFrom([]string{"", "DC-1"}).Draw(t, "siteId"),
	}
	u, err := NewWorkUnit("wu-1", pid, shared.NewCPT(propNow), "ref",
		WithSKU(h.sku), WithLineNo(h.lineNo), WithSiteId(h.siteId), WithBlockedBy(h.blockedBy))
	if err != nil {
		t.Fatal(err)
	}
	h.unit = u
	return h
}

func runWorkUnitModel(t *rapid.T, cov *modelCoverage) {
	h := newUnitHarness(t)
	cov.repeat(t, map[string]func(*rapid.T){
		"release": h.release, "complete": h.complete, "cancel": h.cancel, "unblock": h.unblock,
	}, h.check, h.states)
}

// TestWorkUnitLifecycleModelProp: any command sequence follows Pending -> Released -> Completed
// (Pending -> Cancelled), with the model's exact errors and timestamps; a refused command
// changes nothing, Unblock only clears the wait, the construction attributes never change, and
// Rehydrate(snapshot) gives a unit with the same view and the same next transitions.
func TestWorkUnitLifecycleModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runWorkUnitModel(t, nil) })
}

// TestWorkUnitLifecycleModelPropCoverage: every command ran and every state (plus a blocked
// unit) was reached.
func TestWorkUnitLifecycleModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runWorkUnitModel(t, cov) })
	cov.require(t, "Pending", "Released", "Completed", "Cancelled", "blocked")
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

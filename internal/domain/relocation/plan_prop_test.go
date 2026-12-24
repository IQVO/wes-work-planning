package relocation

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

var propApproved = time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)

func drawMoves(t *rapid.T) []MoveInput {
	slot := rapid.SampledFrom([]string{"A", "B", "C"})
	return rapid.SliceOfN(rapid.Custom(func(t *rapid.T) MoveInput {
		kind := rapid.SampledFrom([]string{"Relocate", "Assign", "Vacate"}).Draw(t, "kind")
		in := MoveInput{SKU: "sku", Kind: kind}
		if kind != "Assign" {
			in.FromSlot = slot.Draw(t, "from")
		}
		if kind != "Vacate" {
			in.ToSlot = slot.Draw(t, "to")
		}
		return in
	}), 2, 8).Draw(t, "moves")
}

// TestPredecessorsProp: for any valid plan the predecessor relation is a forest: every edge links
// two distinct in-range moves, the predecessor vacates the slot the move wants, and following
// predecessors always terminates (no deadlocked cycle of moves each waiting on the next).
func TestPredecessorsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		inputs := drawMoves(t)
		p, err := NewPlan("plan", "site", propApproved, "", inputs)
		if err != nil {
			// only a move onto its own slot is invalid in this generator
			if !errors.Is(err, workunit.ErrInvalidRelocationMove) {
				t.Fatalf("unclassified error %v", err)
			}
			t.Skip()
		}
		moves, pred := p.Moves(), p.Predecessors()
		checkEdges(t, moves, pred)
		for start := range moves {
			if !chainEnds(pred, start, len(moves)) {
				t.Fatalf("predecessor chain from move %d cycles: %v", start, pred)
			}
		}
	})
}

func checkEdges(t *rapid.T, moves []Move, pred map[int]int) {
	for to, from := range pred {
		if to == from || to < 0 || to >= len(moves) || from < 0 || from >= len(moves) {
			t.Fatalf("bad edge %d -> %d over %d moves", to, from, len(moves))
		}
		if moves[from].Move.FromSlot == "" || moves[from].Move.FromSlot != moves[to].Move.ToSlot {
			t.Fatalf("move %d waits on %d, which does not vacate slot %q", to, from, moves[to].Move.ToSlot)
		}
	}
}

// chainEnds reports whether following predecessors from start reaches a move that waits on nothing.
func chainEnds(pred map[int]int, start, n int) bool {
	cur := start
	for range n + 1 {
		next, ok := pred[cur]
		if !ok {
			return true
		}
		cur = next
	}
	return false
}

// TestPlanMovesAreSequencedProp: a plan keeps its moves in input order with consecutive move
// sequence numbers, and its receipt reports the count; WorkUnitId is injective in (plan, seq).
func TestPlanMovesAreSequencedProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		inputs := drawMoves(t)
		p, err := NewPlan("plan", "site", propApproved, "", inputs)
		if err != nil {
			t.Skip()
		}
		moves := p.Moves()
		if len(moves) != len(inputs) || p.Receipt().MoveCount != len(inputs) {
			t.Fatalf("%d moves in, %d out, receipt %d", len(inputs), len(moves), p.Receipt().MoveCount)
		}
		seen := map[string]bool{}
		for i, m := range moves {
			if m.Move.MoveSeq != i {
				t.Fatalf("move %d carries sequence %d", i, m.Move.MoveSeq)
			}
			id := WorkUnitId(p.Id(), m.Move.MoveSeq)
			if seen[id] {
				t.Fatalf("work unit id %q repeats", id)
			}
			seen[id] = true
		}
	})
}

func drawReceipt(t *rapid.T, label string) Receipt {
	return Receipt{
		PlanId:     rapid.SampledFrom([]string{"p1", "p2", "p3"}).Draw(t, label+"id"),
		SiteId:     "site",
		ApprovedAt: propApproved.Add(time.Duration(rapid.IntRange(0, 2).Draw(t, label+"at")) * time.Hour),
	}
}

// TestDecideProp: for two distinct plans of one site exactly one supersedes the other (a total
// order independent of delivery order), a replay of the latest plan is AlreadyApplied, and a site
// with no plan applies anything.
func TestDecideProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := drawReceipt(t, "a"), drawReceipt(t, "b")
		if got := Decide(a, nil); got != Apply {
			t.Fatalf("first plan of a site: %v, want Apply", got)
		}
		if got := Decide(a, &a); got != AlreadyApplied {
			t.Fatalf("replay: %v, want AlreadyApplied", got)
		}
		if a.Supersedes(a) {
			t.Fatalf("%+v supersedes itself", a)
		}
		if distinct := a.PlanId != b.PlanId || !a.ApprovedAt.Equal(b.ApprovedAt); distinct && a.Supersedes(b) == b.Supersedes(a) {
			t.Fatalf("receipts %+v and %+v: exactly one must supersede the other", a, b)
		}
		if a.PlanId == b.PlanId {
			return
		}
		ab, ba := Decide(a, &b), Decide(b, &a)
		if (ab == Apply) == (ba == Apply) {
			t.Fatalf("plans %+v and %+v: Decide(a,b)=%v Decide(b,a)=%v, exactly one must apply", a, b, ab, ba)
		}
	})
}

package shared

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// TestQuantityProp: a quantity is accepted exactly when non-negative; Add is commutative and has
// 0 as identity; Subtract is refused exactly when it would go negative and otherwise inverts Add.
func TestQuantityProp(t *testing.T) {
	small := rapid.IntRange(-3, 1_000_000)
	rapid.Check(t, func(t *rapid.T) {
		a, b := small.Draw(t, "a"), small.Draw(t, "b")
		qa, errA := NewQuantity(a)
		if (errA == nil) != (a >= 0) || (errA != nil && !errors.Is(errA, ErrInvalidQuantity)) {
			t.Fatalf("NewQuantity(%d) error = %v", a, errA)
		}
		qb, errB := NewQuantity(b)
		if errA != nil || errB != nil {
			return
		}
		if qa.Add(qb) != qb.Add(qa) || qa.Add(Quantity{}) != qa {
			t.Fatalf("Add is not commutative with identity 0 for %d, %d", a, b)
		}
		diff, err := qa.Subtract(qb)
		if (err == nil) != (a >= b) {
			t.Fatalf("%d - %d error = %v", a, b, err)
		}
		if err == nil && diff.Add(qb) != qa {
			t.Fatalf("(%d - %d) + %d = %d", a, b, b, diff.Add(qb).Value())
		}
	})
}

// TestPathIdProp: a path id is accepted exactly when non-empty and then round-trips; equality is
// string equality.
func TestPathIdProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, b := rapid.String().Draw(t, "a"), rapid.SampledFrom([]string{"", "x", "pick-a"}).Draw(t, "b")
		pa, err := NewPathId(a)
		if (err == nil) != (a != "") || (err != nil && !errors.Is(err, ErrInvalidPathId)) {
			t.Fatalf("NewPathId(%q) error = %v", a, err)
		}
		if err != nil {
			return
		}
		pb, _ := NewPathId(b)
		if pa.String() != a || pa.Equals(pb) != (a == b) {
			t.Fatalf("PathId %q: String=%q Equals(%q)=%v", a, pa.String(), b, pa.Equals(pb))
		}
	})
}

// TestCPTOrderProp: Before is a strict order consistent with Equals.
func TestCPTOrderProp(t *testing.T) {
	base := time.Date(2026, 10, 8, 8, 0, 0, 0, time.UTC)
	rapid.Check(t, func(t *rapid.T) {
		a := NewCPT(base.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "a")) * time.Minute))
		b := NewCPT(base.Add(time.Duration(rapid.IntRange(0, 3).Draw(t, "b")) * time.Minute))
		if a.Before(a) || (a.Before(b) && b.Before(a)) || (a.Equals(b) != (!a.Before(b) && !b.Before(a))) {
			t.Fatalf("CPT order broken for %v and %v", a.Time(), b.Time())
		}
	})
}

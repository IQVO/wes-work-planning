package workunit

import (
	"errors"
	"testing"
)

// WithWorkKind records a validated non-transfer kind: "" is "no kind given"
// (a no-op, never an error, the unit stays plain order work), a declared
// kind is stamped as given, and a kind ParseWorkKind rejects fails
// construction without stamping anything.
func TestWithWorkKind_EmptyKindIsANoOp(t *testing.T) {
	w := mustWorkUnit(t)
	if err := WithWorkKind("")(w); err != nil {
		t.Fatalf("an empty kind must not be an error: %v", err)
	}
	if w.WorkKind() != "" {
		t.Fatalf("an empty kind must not be stamped, got %q", w.WorkKind())
	}
}

func TestWithWorkKind_StampsADeclaredKind(t *testing.T) {
	for _, kind := range []WorkKind{WorkKindRelocate, WorkKindReplenish} {
		w := mustWorkUnit(t)
		if err := WithWorkKind(kind)(w); err != nil {
			t.Fatalf("%s: unexpected error: %v", kind, err)
		}
		if w.WorkKind() != kind {
			t.Fatalf("%s: kind = %q", kind, w.WorkKind())
		}
	}
}

func TestWithWorkKind_RejectsAnUndeclaredKind(t *testing.T) {
	w := mustWorkUnit(t)
	if err := WithWorkKind("PICK")(w); !errors.Is(err, ErrUnknownWorkKind) {
		t.Fatalf("err = %v, want %v", err, ErrUnknownWorkKind)
	}
	if w.WorkKind() != "" {
		t.Fatalf("a rejected kind must not be stamped, got %q", w.WorkKind())
	}
}

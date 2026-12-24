package main

import (
	"testing"

	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// ADR-0053: PICK_SOURCE_MODE is read once; default slotplan; a typo refuses
// to boot rather than silently keeping today's behaviour.
func TestLoadPickSourceMode(t *testing.T) {
	get := func(v string) func(string) string { return func(string) string { return v } }
	if m, err := loadPickSourceMode(get("")); err != nil || m != usecases.PickSourceSlotplan {
		t.Fatalf("default = %v, %v", m, err)
	}
	if m, err := loadPickSourceMode(get("allocation")); err != nil || m != usecases.PickSourceAllocation {
		t.Fatalf("allocation = %v, %v", m, err)
	}
	if _, err := loadPickSourceMode(get("alocation")); err == nil {
		t.Fatal("a typo must refuse to boot")
	}
}

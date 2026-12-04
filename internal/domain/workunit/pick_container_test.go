package workunit

import (
	"errors"
	"strings"
	"testing"
)

// ADR-0053: a pick plan may name the container (tote) it is taken from.

func TestPickPlan_WithContainerID(t *testing.T) {
	plan, err := NewPickPlan("SKU-1", 4, "EACH", "AS-BIN-1")
	if err != nil {
		t.Fatal(err)
	}
	if plan.ContainerID != "" {
		t.Fatalf("a plan has no container id until one is stated, got %q", plan.ContainerID)
	}
	got, err := plan.WithContainerID("  TOTE-0001 ")
	if err != nil {
		t.Fatalf("WithContainerID: %v", err)
	}
	if got.ContainerID != "TOTE-0001" || got.FromBin != "AS-BIN-1" || got.Quantity != 4 {
		t.Fatalf("plan = %+v", got)
	}
}

func TestPickPlan_WithContainerIDRefusesMalformed(t *testing.T) {
	plan, _ := NewPickPlan("SKU-1", 4, "EACH", "")
	for _, bad := range []string{"has space", "bad/slash", strings.Repeat("A", 65)} {
		if _, err := plan.WithContainerID(bad); !errors.Is(err, ErrInvalidPickPlan) {
			t.Errorf("WithContainerID(%q) err = %v, want ErrInvalidPickPlan", bad, err)
		}
	}
	if got, err := plan.WithContainerID(""); err != nil || got.ContainerID != "" {
		t.Errorf("empty container id must stay unset, got %+v, %v", got, err)
	}
}

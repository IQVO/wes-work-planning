package release_test

import (
	"errors"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

func newAutomationPool(t *testing.T) *release.WorkPool {
	t.Helper()
	id, err := shared.NewPathId("gtp-a")
	if err != nil {
		t.Fatal(err)
	}
	return release.NewWorkPool(id, release.ReleaseFed, 10, 100)
}

func TestWorkPool_AutomationBindings_DefaultNone(t *testing.T) {
	if got := newAutomationPool(t).AutomationBindings(); len(got) != 0 {
		t.Fatalf("a new pool has bindings %v, want none", got)
	}
}

func TestWorkPool_SetAutomationBindings(t *testing.T) {
	asrs := automation.Binding{Kind: automation.KindASRS, ID: "A1"}
	amr := automation.Binding{Kind: automation.KindAMRFleet, ID: "R1"}
	p := newAutomationPool(t)

	changed, err := p.SetAutomationBindings([]automation.Binding{asrs, amr, asrs})
	if err != nil || !changed {
		t.Fatalf("set = %v, %v; want changed", changed, err)
	}
	if got := p.AutomationBindings(); len(got) != 2 || got[0] != asrs || got[1] != amr {
		t.Fatalf("bindings = %v, want [asrs amr] (duplicates dropped, order kept)", got)
	}
	if changed, _ := p.SetAutomationBindings([]automation.Binding{asrs, amr}); changed {
		t.Fatal("an identical repeat must report unchanged")
	}
	if changed, _ := p.SetAutomationBindings(nil); !changed || len(p.AutomationBindings()) != 0 {
		t.Fatal("an empty list clears the bindings")
	}
	if changed, _ := p.SetAutomationBindings(nil); changed {
		t.Fatal("clearing nothing is unchanged")
	}
}

func TestWorkPool_SetAutomationBindings_Validates(t *testing.T) {
	p := newAutomationPool(t)
	for name, bad := range map[string][]automation.Binding{
		"empty id":     {{Kind: automation.KindASRS, ID: ""}},
		"unknown kind": {{Kind: "CONVEYOR", ID: "C1"}},
	} {
		if _, err := p.SetAutomationBindings(bad); !errors.Is(err, release.ErrInvalidAutomationBinding) {
			t.Errorf("%s: err = %v, want ErrInvalidAutomationBinding", name, err)
		}
	}
	many := make([]automation.Binding, 0, release.MaxAutomationBindings+1)
	for i := 0; i <= release.MaxAutomationBindings; i++ {
		many = append(many, automation.Binding{Kind: automation.KindStation, ID: string(rune('a' + i))})
	}
	if _, err := p.SetAutomationBindings(many); !errors.Is(err, release.ErrInvalidAutomationBinding) {
		t.Errorf("too many bindings: err = %v", err)
	}
	if len(p.AutomationBindings()) != 0 {
		t.Error("a refused set must leave the pool untouched")
	}
}

func TestWorkPool_SetAutomationBindings_BoundIsExactlyMax(t *testing.T) {
	p := newAutomationPool(t)
	at := func(n int) []automation.Binding {
		out := make([]automation.Binding, n)
		for i := range out {
			out[i] = automation.Binding{Kind: automation.KindStation, ID: string(rune('a' + i))}
		}
		return out
	}
	if _, err := p.SetAutomationBindings(at(release.MaxAutomationBindings)); err != nil {
		t.Fatalf("exactly %d bindings must be accepted: %v", release.MaxAutomationBindings, err)
	}
	if _, err := p.SetAutomationBindings(at(release.MaxAutomationBindings + 1)); !errors.Is(err, release.ErrInvalidAutomationBinding) {
		t.Fatalf("%d bindings: err = %v, want ErrInvalidAutomationBinding", release.MaxAutomationBindings+1, err)
	}
	// The bound is on what the caller sent: a long list of one subsystem is
	// refused too (the REST schema's maxItems), not silently deduplicated.
	same := make([]automation.Binding, release.MaxAutomationBindings+1)
	for i := range same {
		same[i] = automation.Binding{Kind: automation.KindASRS, ID: "A1"}
	}
	if _, err := p.SetAutomationBindings(same); !errors.Is(err, release.ErrInvalidAutomationBinding) {
		t.Fatalf("duplicates over the bound: err = %v, want ErrInvalidAutomationBinding", err)
	}
}

func TestWorkPool_AutomationBindingsAreCopiedOut(t *testing.T) {
	p := newAutomationPool(t)
	_, _ = p.SetAutomationBindings([]automation.Binding{{Kind: automation.KindASRS, ID: "A1"}})
	p.AutomationBindings()[0].ID = "tampered"
	if p.AutomationBindings()[0].ID != "A1" {
		t.Fatal("AutomationBindings leaks the pool's slice")
	}
}

func TestAutomationHeldError_IsTheSentinelAndNamesTheSubsystem(t *testing.T) {
	err := error(&release.AutomationHeldError{Binding: automation.Binding{Kind: automation.KindASRS, ID: "A1"}, Reason: automation.ReasonUnavailable})
	if !errors.Is(err, release.ErrAutomationHeld) {
		t.Fatal("AutomationHeldError must match ErrAutomationHeld")
	}
	if msg := err.Error(); msg == "" || !contains(msg, "ASRS/A1") || !contains(msg, "UNAVAILABLE") {
		t.Fatalf("message %q must name the subsystem and the reason", msg)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

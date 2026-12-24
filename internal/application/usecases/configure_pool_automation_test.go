package usecases_test

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

func TestConfigurePool_AutomationBindings(t *testing.T) {
	f := newFixture()
	uc := usecases.NewConfigurePool(f.pools)
	pathId, _ := shared.NewPathId("gtp-a")
	ctx := context.Background()
	bind := []automation.Binding{{Kind: automation.KindASRS, ID: "A1"}}

	pool, err := uc.Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 9, AutomationBindings: &bind})
	if err != nil || len(pool.AutomationBindings()) != 1 {
		t.Fatalf("configure with bindings = %v, %v", pool, err)
	}
	stored, _ := f.pools.FindByPathId(ctx, pathId)
	if len(stored.AutomationBindings()) != 1 || stored.Version() != 1 {
		t.Fatalf("stored bindings=%v version=%d, want 1 binding at version 1", stored.AutomationBindings(), stored.Version())
	}

	// Absent member leaves the bindings untouched (a legacy PUT body).
	if _, err := uc.Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 12}); err != nil {
		t.Fatal(err)
	}
	stored, _ = f.pools.FindByPathId(ctx, pathId)
	if len(stored.AutomationBindings()) != 1 || stored.WIPLimit() != 12 {
		t.Fatalf("a PUT without automationBindings changed them: %v", stored.AutomationBindings())
	}

	// An identical repeat writes nothing.
	before := stored.Version()
	if _, err := uc.Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 12, AutomationBindings: &bind}); err != nil {
		t.Fatal(err)
	}
	again, _ := f.pools.FindByPathId(ctx, pathId)
	if again.Version() != before {
		t.Fatalf("version %d -> %d on an identical repeat", before, again.Version())
	}

	// An empty list clears.
	none := []automation.Binding{}
	if _, err := uc.Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 12, AutomationBindings: &none}); err != nil {
		t.Fatal(err)
	}
	cleared, _ := f.pools.FindByPathId(ctx, pathId)
	if len(cleared.AutomationBindings()) != 0 {
		t.Fatalf("bindings after clear = %v", cleared.AutomationBindings())
	}
}

func TestConfigurePool_InvalidBindingWritesNothing(t *testing.T) {
	f := newFixture()
	pathId, _ := shared.NewPathId("gtp-a")
	bad := []automation.Binding{{Kind: "CONVEYOR", ID: "x"}}
	_, err := usecases.NewConfigurePool(f.pools).Execute(context.Background(), usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 9, AutomationBindings: &bad})
	if !errors.Is(err, release.ErrInvalidAutomationBinding) {
		t.Fatalf("err = %v, want ErrInvalidAutomationBinding", err)
	}
	if _, err := f.pools.FindByPathId(context.Background(), pathId); err == nil {
		t.Fatal("a refused configuration created the pool")
	}
}

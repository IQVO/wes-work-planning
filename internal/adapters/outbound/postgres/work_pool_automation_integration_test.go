//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// ADR-0052: a pool's automation bindings persist (JSONB, migration 0018),
// survive a reload and every later save, and a pool that never had any stays
// a NULL column. enforce over real Postgres refuses a held pool.
func TestWorkPool_Postgres_AutomationBindingsPersist(t *testing.T) {
	ctx := context.Background()
	db := outboxDB(t)
	pools := postgres.NewWorkPoolRepo(db)
	pathId := mustPath(t, "gtp-a")
	bind := []automation.Binding{{Kind: automation.KindASRS, ID: "A1"}, {Kind: automation.KindStation, ID: "ST1"}}

	configure := usecases.NewConfigurePool(pools)
	if _, err := configure.Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 9, AutomationBindings: &bind}); err != nil {
		t.Fatalf("configure: %v", err)
	}
	stored, err := pools.FindByPathId(ctx, pathId)
	if err != nil {
		t.Fatal(err)
	}
	if got := stored.AutomationBindings(); len(got) != 2 || got[0] != bind[0] || got[1] != bind[1] {
		t.Fatalf("stored bindings = %v, want %v", got, bind)
	}

	// A later save of another change (WIP limit) keeps the bindings.
	if _, err := configure.Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 11}); err != nil {
		t.Fatal(err)
	}
	again, _ := pools.FindByPathId(ctx, pathId)
	if len(again.AutomationBindings()) != 2 || again.WIPLimit() != 11 {
		t.Fatalf("after a WIP change: bindings=%v limit=%d", again.AutomationBindings(), again.WIPLimit())
	}

	// A pool nobody bound is a NULL column.
	plain := mustPath(t, "gtp-plain")
	if _, err := configure.Execute(ctx, usecases.ConfigurePoolRequest{PathId: plain, Mode: release.ReleaseFed, WIPLimit: 3}); err != nil {
		t.Fatal(err)
	}
	var isNull bool
	if err := db.QueryRow(ctx, `SELECT automation_bindings IS NULL FROM work_pools WHERE path_id = $1`, plain.String()).Scan(&isNull); err != nil || !isNull {
		t.Fatalf("automation_bindings IS NULL = %v, %v; want true for an unbound pool", isNull, err)
	}
}

func TestReleaseNextWork_Postgres_EnforceRefusesAHeldPool(t *testing.T) {
	ctx := context.Background()
	db := outboxDB(t)
	pools, workUnits := postgres.NewWorkPoolRepo(db), postgres.NewWorkUnitRepo(db)
	capacity := postgres.NewAutomationCapacityRepo(db)
	uow := postgres.NewUnitOfWork(db)
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)}
	pathId := mustPath(t, "gtp-a")

	bind := []automation.Binding{{Kind: automation.KindASRS, ID: "A1"}}
	if _, err := usecases.NewConfigurePool(pools).Execute(ctx, usecases.ConfigurePoolRequest{PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 5, AutomationBindings: &bind}); err != nil {
		t.Fatal(err)
	}
	enqueue := usecases.NewEnqueueWorkUnit(workUnits, pools, publisher, clock).WithUnitOfWork(uow)
	if _, err := enqueue.Execute(ctx, usecases.EnqueueWorkUnitRequest{WorkUnitId: "wu-1", PathId: pathId, CPT: shared.NewCPT(clock.At.Add(time.Hour)), Reference: "ref"}); err != nil {
		t.Fatal(err)
	}
	if _, err := capacity.Upsert(ctx, automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusUnavailable, MeasuredAt: clock.At}, "e1", clock.At); err != nil {
		t.Fatal(err)
	}

	uc := usecases.NewReleaseNextWork(pools, workUnits, publisher, clock).WithUnitOfWork(uow).
		WithAutomation(capacity, automation.ModeEnforce, automation.Config{}, nil)
	var held *release.AutomationHeldError
	if _, err := uc.Execute(ctx, usecases.ReleaseNextWorkRequest{PathId: pathId}); !errors.As(err, &held) {
		t.Fatalf("err = %v, want AutomationHeldError", err)
	}

	if _, err := capacity.Upsert(ctx, automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusAvailable, MeasuredAt: clock.At.Add(time.Minute)}, "e2", clock.At); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Execute(ctx, usecases.ReleaseNextWorkRequest{PathId: pathId}); err != nil {
		t.Fatalf("release after recovery: %v", err)
	}
}

//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0053: the pick plan's container id survives a Postgres round trip,
// and a plan without one reads back without one.
func TestWorkUnitRepo_PickContainerIDRoundTrip(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	repo := postgres.NewWorkUnitRepo(pool)
	pathId, _ := shared.NewPathId("PICK")
	cpt := shared.NewCPT(time.Date(2026, 12, 4, 23, 0, 0, 0, time.UTC))
	for id, container := range map[string]string{"wu-pc-1": "TOTE-0001", "wu-pc-2": ""} {
		plan, err := workunit.NewPickPlan("SKU-1", 3, "EACH", "AS-BIN-1")
		if err != nil {
			t.Fatal(err)
		}
		if plan, err = plan.WithContainerID(container); err != nil {
			t.Fatal(err)
		}
		unit, err := workunit.NewWorkUnit(id, pathId, cpt, "ord-1", workunit.WithPick(plan))
		if err != nil {
			t.Fatal(err)
		}
		if err := repo.Save(ctx, unit); err != nil {
			t.Fatalf("Save %s: %v", id, err)
		}
		got, err := repo.FindById(ctx, id)
		if err != nil {
			t.Fatalf("FindById %s: %v", id, err)
		}
		back, ok := got.Pick()
		if !ok || back.ContainerID != container || back.FromBin != "AS-BIN-1" {
			t.Errorf("%s: plan = %+v ok=%v, want container %q", id, back, ok, container)
		}
	}
}

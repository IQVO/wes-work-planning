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

// ADR-0062 on a real Postgres: state Shorted and shorted_at round-trip.
func TestWorkUnitRepo_ShortedRoundTrip(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	repo := postgres.NewWorkUnitRepo(pool)
	at := time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)

	unit, err := workunit.NewWorkUnit("wu-short", mustPath(t, "pick-a"), shared.NewCPT(at.Add(time.Hour)), "order-s")
	if err != nil {
		t.Fatal(err)
	}
	if err := unit.Release(at); err != nil {
		t.Fatal(err)
	}
	if err := unit.Short(at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := repo.Save(ctx, unit); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := repo.FindById(ctx, "wu-short")
	if err != nil || got.State() != workunit.Shorted || got.ShortedAt() == nil || !got.ShortedAt().Equal(at.Add(time.Minute)) {
		t.Fatalf("round trip = %v, %v", got, err)
	}
}

//go:build integration

package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

func TestPathBacklogRepo_GroupsClaimsAndVersions(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	now := time.Date(2026, 8, 21, 8, 0, 0, 0, time.UTC)
	early, late := now.Add(2*time.Hour), now.Add(8*time.Hour)
	seed := []struct {
		id, site, state string
		cpt             time.Time
		completedAt     *time.Time
	}{
		{"a", "site-1", "Pending", early, nil},
		{"b", "site-1", "Released", early, nil},
		{"c", "site-1", "Pending", late, nil},
		{"d", "site-1", "Completed", early, ptr(now.Add(-time.Minute))},
		{"e", "site-1", "Completed", early, ptr(now.Add(-time.Hour))},
		{"f", "site-1", "Cancelled", early, nil},
		{"g", "", "Pending", early, nil},
	}
	for _, u := range seed {
		if _, err := pool.Exec(ctx, `
			INSERT INTO work_units (id, path_id, cpt, reference, state, completed_at, site_id)
			VALUES ($1, 'pick-a', $2, $1, $3, $4, $5)`, u.id, u.cpt, u.state, u.completedAt, u.site); err != nil {
			t.Fatal(err)
		}
	}
	repo := postgres.NewPathBacklogRepo(pool)
	pathId, _ := shared.NewPathId("pick-a")
	key := shared.PathBacklogKey{SiteId: "site-1", PathId: pathId}

	keys, err := repo.Keys(ctx)
	if err != nil || len(keys) != 1 || keys[0] != key {
		t.Fatalf("keys = %v, err %v", keys, err)
	}
	if n, err := repo.SitelessOpenUnits(ctx); err != nil || n != 1 {
		t.Fatalf("siteless = %d, err %v", n, err)
	}
	backlog, err := repo.Backlog(ctx, key, now.Add(-30*time.Minute), now)
	if err != nil {
		t.Fatal(err)
	}
	want := []shared.BacklogBucket{{CutoffAt: early, PendingUnits: 1, ReleasedUnits: 1}, {CutoffAt: late, PendingUnits: 1}}
	if backlog.CompletedUnits != 1 || len(backlog.Buckets) != 2 || backlog.Buckets[0] != want[0] || backlog.Buckets[1] != want[1] {
		t.Fatalf("backlog = %+v", backlog)
	}

	uow := postgres.NewUnitOfWork(pool)
	saved := shared.PathBacklogPublication{Version: 1, ObservedAt: now, Open: true}
	if err := uow.Execute(ctx, func(tx context.Context) error {
		last, claimed, err := repo.Claim(tx, key)
		if err != nil || !claimed || last.Version != 0 {
			t.Fatalf("first claim = %+v %v %v", last, claimed, err)
		}
		// A second transaction skips the held row instead of waiting.
		if err := uow.Execute(ctx, func(other context.Context) error {
			_, claimed, err := repo.Claim(other, key)
			if claimed {
				t.Error("a held key was claimed twice")
			}
			return err
		}); err != nil {
			return err
		}
		return repo.Save(tx, key, saved)
	}); err != nil {
		t.Fatal(err)
	}
	if err := uow.Execute(ctx, func(tx context.Context) error {
		last, _, err := repo.Claim(tx, key)
		if last.Version != 1 || !last.Open || !last.ObservedAt.Equal(now) {
			t.Errorf("reloaded = %+v", last)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// A drained key stays listed until its empty snapshot is recorded.
	if _, err := pool.Exec(ctx, `UPDATE work_units SET state = 'Cancelled'`); err != nil {
		t.Fatal(err)
	}
	if keys, err := repo.Keys(ctx); err != nil || len(keys) != 1 {
		t.Fatalf("keys after drain = %v, err %v", keys, err)
	}
}

func ptr(t time.Time) *time.Time { return &t }

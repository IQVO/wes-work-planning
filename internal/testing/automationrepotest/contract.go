// Package automationrepotest is the ONE contract suite every
// ports.AutomationCapacityRepo implementation (the in-memory twin and
// Postgres) must pass.
package automationrepotest

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

var t0 = time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)

func asrs(id string, status automation.Status, measured time.Time) automation.Capacity {
	return automation.Capacity{
		Kind: automation.KindASRS, ID: id, Status: status,
		UnitsTotal: 4, UnitsAvailable: 3, OpenWork: 7, CapacityPerHour: 120,
		BufferLimit: 0, Occupied: 0, QueueDepth: 0, MeasuredAt: measured,
	}
}

// Run executes the suite; newRepo must return an EMPTY repo per call.
func Run(t *testing.T, newRepo func(t *testing.T) ports.AutomationCapacityRepo) {
	t.Run("an unknown binding is absent from the snapshot", func(t *testing.T) {
		got := snapshot(t, newRepo(t), automation.Binding{Kind: automation.KindASRS, ID: "A1"})
		if len(got) != 0 {
			t.Fatalf("snapshot = %+v, want empty", got)
		}
	})
	t.Run("no bindings is an empty snapshot", func(t *testing.T) {
		repo := newRepo(t)
		upsert(t, repo, asrs("A1", automation.StatusAvailable, t0), "e1", true)
		if got := snapshot(t, repo); len(got) != 0 {
			t.Fatalf("snapshot = %+v, want empty", got)
		}
	})
	t.Run("every field round-trips", func(t *testing.T) {
		repo := newRepo(t)
		st := automation.Capacity{Kind: automation.KindStation, ID: "ST1", Status: automation.StatusDegraded,
			UnitsTotal: 2, UnitsAvailable: 1, OpenWork: 3, CapacityPerHour: 60, BufferLimit: 5, Occupied: 4, QueueDepth: 6, MeasuredAt: t0}
		upsert(t, repo, st, "e1", true)
		got := snapshot(t, repo, st.Binding())
		if len(got) != 1 || !same(got[0], st) {
			t.Fatalf("snapshot = %+v, want %+v", got, st)
		}
	})
	t.Run("a newer measured_at replaces", func(t *testing.T) {
		repo := newRepo(t)
		upsert(t, repo, asrs("A1", automation.StatusAvailable, t0), "e1", true)
		upsert(t, repo, asrs("A1", automation.StatusUnavailable, t0.Add(time.Second)), "e2", true)
		got := snapshot(t, repo, automation.Binding{Kind: automation.KindASRS, ID: "A1"})
		if len(got) != 1 || got[0].Status != automation.StatusUnavailable {
			t.Fatalf("snapshot = %+v, want UNAVAILABLE", got)
		}
	})
	t.Run("an older measured_at is dropped", func(t *testing.T) {
		repo := newRepo(t)
		upsert(t, repo, asrs("A1", automation.StatusUnavailable, t0.Add(time.Minute)), "e1", true)
		upsert(t, repo, asrs("A1", automation.StatusAvailable, t0), "e2", false)
		got := snapshot(t, repo, automation.Binding{Kind: automation.KindASRS, ID: "A1"})
		if len(got) != 1 || got[0].Status != automation.StatusUnavailable {
			t.Fatalf("snapshot = %+v, want the newer UNAVAILABLE kept", got)
		}
	})
	t.Run("the same measured_at is stored again (a redelivery is harmless)", func(t *testing.T) {
		repo := newRepo(t)
		upsert(t, repo, asrs("A1", automation.StatusAvailable, t0), "e1", true)
		upsert(t, repo, asrs("A1", automation.StatusAvailable, t0), "e2", true)
	})
	t.Run("kind and id key independent rows and only bound rows are returned", func(t *testing.T) {
		repo := newRepo(t)
		upsert(t, repo, asrs("A1", automation.StatusAvailable, t0), "e1", true)
		upsert(t, repo, asrs("A2", automation.StatusUnavailable, t0), "e2", true)
		amr := asrs("A1", automation.StatusDegraded, t0)
		amr.Kind = automation.KindAMRFleet
		upsert(t, repo, amr, "e3", true)
		got := snapshot(t, repo,
			automation.Binding{Kind: automation.KindASRS, ID: "A2"},
			automation.Binding{Kind: automation.KindAMRFleet, ID: "A1"},
			automation.Binding{Kind: automation.KindStation, ID: "none"})
		if len(got) != 2 {
			t.Fatalf("snapshot = %+v, want the two stored bindings", got)
		}
	})
}

func upsert(t *testing.T, repo ports.AutomationCapacityRepo, c automation.Capacity, eventId string, want bool) {
	t.Helper()
	stored, err := repo.Upsert(context.Background(), c, eventId, t0.Add(time.Hour))
	if err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	if stored != want {
		t.Fatalf("Upsert(%s %v) stored = %v, want %v", c.Binding().Key(), c.MeasuredAt, stored, want)
	}
}

func snapshot(t *testing.T, repo ports.AutomationCapacity, b ...automation.Binding) []automation.Capacity {
	t.Helper()
	got, err := repo.Snapshot(context.Background(), b)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	return got
}

func same(a, b automation.Capacity) bool {
	am, bm := a.MeasuredAt, b.MeasuredAt
	a.MeasuredAt, b.MeasuredAt = time.Time{}, time.Time{}
	return a == b && am.Equal(bm)
}

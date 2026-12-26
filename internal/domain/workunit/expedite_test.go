package workunit_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

var expediteAt = time.Date(2026, 10, 17, 9, 0, 0, 0, time.UTC)

func expeditable(t *testing.T, priority string) *workunit.WorkUnit {
	t.Helper()
	move, err := workunit.NewReplenishmentMove("r", "SKU-1", "RSV", "FWD", 6, priority)
	if err != nil {
		t.Fatalf("move: %v", err)
	}
	u, err := workunit.NewWorkUnit("replenish-r", shared.PathId{}, shared.NewCPT(expediteAt.Add(8*time.Hour)), "r", workunit.WithReplenishment(move))
	if err != nil {
		t.Fatalf("unit: %v", err)
	}
	return u
}

func TestExpediteReplenishment(t *testing.T) {
	cases := []struct {
		name, priority string
		offset         time.Duration
		changed        bool
		wantOffset     time.Duration
	}{
		{"raises and advances", "NORMAL", time.Hour, true, time.Hour},
		{"raises, keeps an earlier cpt", "NORMAL", 9 * time.Hour, true, 8 * time.Hour},
		{"advances an urgent unit", "URGENT", time.Hour, true, time.Hour},
		{"nothing to change", "URGENT", 8 * time.Hour, false, 8 * time.Hour},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			u := expeditable(t, c.priority)
			changed, err := u.ExpediteReplenishment(shared.NewCPT(expediteAt.Add(c.offset)))
			if err != nil || changed != c.changed {
				t.Fatalf("changed = %t, %v; want %t", changed, err, c.changed)
			}
			move, _ := u.Replenishment()
			if move.Priority != workunit.ReplenishmentPriorityUrgent || !u.CPT().Time().Equal(expediteAt.Add(c.wantOffset)) {
				t.Errorf("unit = %s %s", move.Priority, u.CPT().Time())
			}
		})
	}
}

func TestExpediteReplenishment_Refusals(t *testing.T) {
	cpt := shared.NewCPT(expediteAt)
	released, cancelled := expeditable(t, "NORMAL"), expeditable(t, "NORMAL")
	if err := released.Release(expediteAt); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := cancelled.Cancel(expediteAt); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	plain, err := workunit.NewWorkUnit("u", shared.PathId{}, cpt, "ref")
	if err != nil {
		t.Fatalf("unit: %v", err)
	}
	for want, u := range map[error]*workunit.WorkUnit{
		workunit.ErrAlreadyReleased:          released,
		workunit.ErrCancelled:                cancelled,
		workunit.ErrInvalidReplenishmentMove: plain,
	} {
		if changed, err := u.ExpediteReplenishment(cpt); changed || !errors.Is(err, want) {
			t.Errorf("err = %v, want %v", err, want)
		}
	}
}

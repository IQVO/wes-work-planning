package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0061: ApplyReplenishmentPriorityRaised moves a still-pending REPLENISH
// unit forward and leaves everything else alone.

var replRaisedAt = replRequestedAt.Add(2 * time.Hour)

func replRaise(eventId, requestId string) usecases.ApplyReplenishmentPriorityRaisedRequest {
	return usecases.ApplyReplenishmentPriorityRaisedRequest{EventId: eventId, OccurredAt: replRaisedAt, RequestId: requestId, Priority: "URGENT"}
}

func raiseFixture(t *testing.T, poolFailures int) (replFixture, *usecases.ApplyReplenishmentPriorityRaised) {
	t.Helper()
	processed := memory.NewProcessedEventRepo()
	f := newReplFixture(t, processedVariant{processed: processed}, replCatalogue(), 0)
	pools := &flakyPools{WorkPoolRepo: f.pools, failures: poolFailures}
	return f, usecases.NewApplyReplenishmentPriorityRaised(f.workUnits, pools, processed)
}

func mustRaise(t *testing.T, uc *usecases.ApplyReplenishmentPriorityRaised, req usecases.ApplyReplenishmentPriorityRaisedRequest, want usecases.ReplenishmentOutcome) {
	t.Helper()
	got, err := uc.Execute(context.Background(), req)
	if err != nil || got != want {
		t.Fatalf("raise = %s, %v; want %s", got, err, want)
	}
}

func (f replFixture) releaseNext(t *testing.T) string {
	t.Helper()
	unit, err := f.release.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: f.pathId})
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	return unit.Id()
}

func TestApplyReplenishmentPriorityRaised_MovesThePendingUnitAhead(t *testing.T) {
	f, raise := raiseFixture(t, 0)
	f.mustPlan(t, replRequest("e1", "older", "NORMAL"))
	f.mustPlan(t, replRequest("e2", "emptied", "NORMAL"))

	mustRaise(t, raise, replRaise("p1", "emptied"), usecases.ReplenishmentExpedited)

	u := f.unit(t, "emptied")
	if m, _ := u.Replenishment(); m.Priority != workunit.ReplenishmentPriorityUrgent {
		t.Errorf("priority = %s", m.Priority)
	}
	if want := replRaisedAt.Add(time.Hour); !u.CPT().Time().Equal(want) {
		t.Errorf("cpt = %s, want %s", u.CPT().Time(), want)
	}
	if got := f.releaseNext(t); got != "replenish-emptied" {
		t.Errorf("released %s first", got)
	}
}

func TestApplyReplenishmentPriorityRaised_FailedAttemptIsRetriedNotSwallowed(t *testing.T) {
	f, raise := raiseFixture(t, 1)
	f.mustPlan(t, replRequest("e1", "r", "NORMAL"))
	if _, err := raise.Execute(context.Background(), replRaise("p1", "r")); !errors.Is(err, errTransient) {
		t.Fatalf("attempt 1: error = %v, want the transient error", err)
	}
	mustRaise(t, raise, replRaise("p1", "r"), usecases.ReplenishmentExpedited)
}

func TestApplyReplenishmentPriorityRaised_NeverPushesTheCPTBack(t *testing.T) {
	f, raise := raiseFixture(t, 0)
	f.mustPlan(t, replRequest("e1", "late", "NORMAL"))
	before := f.unit(t, "late").CPT().Time()
	req := replRaise("p1", "late")
	req.OccurredAt = replRequestedAt.Add(24 * time.Hour)

	mustRaise(t, raise, req, usecases.ReplenishmentExpedited)
	if got := f.unit(t, "late").CPT().Time(); !got.Equal(before) {
		t.Errorf("cpt = %s, want unchanged %s", got, before)
	}
}

func TestApplyReplenishmentPriorityRaised_HorizonIsConfigurable(t *testing.T) {
	f, raise := raiseFixture(t, 0)
	raise.WithUrgentHorizon(10 * time.Minute).WithUrgentHorizon(0)
	f.mustPlan(t, replRequest("e1", "r", "NORMAL"))

	mustRaise(t, raise, replRaise("p1", "r"), usecases.ReplenishmentExpedited)
	if want, got := replRaisedAt.Add(10*time.Minute), f.unit(t, "r").CPT().Time(); !got.Equal(want) {
		t.Errorf("cpt = %s, want %s", got, want)
	}
}

func TestApplyReplenishmentPriorityRaised_NoOps(t *testing.T) {
	f, raise := raiseFixture(t, 0)
	mustRaise(t, raise, replRaise("p0", "ghost"), usecases.ReplenishmentUnknownRequest)

	f.mustPlan(t, replRequest("e1", "r", "NORMAL"))
	mustRaise(t, raise, replRaise("p1", "r"), usecases.ReplenishmentExpedited)
	mustRaise(t, raise, replRaise("p1", "r"), usecases.ReplenishmentAlreadyProcessed)
	mustRaise(t, raise, replRaise("p2", "r"), usecases.ReplenishmentAlreadyUrgent)

	f.releaseNext(t)
	mustRaise(t, raise, replRaise("p3", "r"), usecases.ReplenishmentNotPending)
}

func TestApplyReplenishmentPriorityRaised_RejectsABrokenEvent(t *testing.T) {
	_, raise := raiseFixture(t, 0)
	blank, priority, timeless := replRaise("b1", "  "), replRaise("b2", "r"), replRaise("b3", "r")
	priority.Priority = "NORMAL"
	timeless.OccurredAt = time.Time{}
	for _, c := range []struct {
		req  usecases.ApplyReplenishmentPriorityRaisedRequest
		want error
	}{
		{blank, workunit.ErrInvalidReplenishmentMove},
		{priority, workunit.ErrUnknownReplenishmentPriority},
		{timeless, usecases.ErrInvalidReplenishmentRequest},
	} {
		if _, err := raise.Execute(context.Background(), c.req); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.req.EventId, err, c.want)
		}
	}
}

package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

var countDueAt = time.Date(2026, 8, 22, 22, 0, 0, 0, time.UTC)

type countFixture struct {
	workUnits *memory.WorkUnitRepo
	pools     *memory.WorkPoolRepo
	raised    *usecases.ApplyCountTaskRaised
	completed *usecases.ApplyCountTaskCompleted
	release   *usecases.ReleaseNextWork
}

func newCountFixture(v processedVariant, catalogue ports.PathCatalogue) countFixture {
	workUnits := memory.NewWorkUnitRepo()
	pools := memory.NewWorkPoolRepo()
	clock := memory.FixedClock{At: countDueAt.Add(-time.Hour)}
	publisher := events.NewLogPublisher(nil)
	return countFixture{
		workUnits: workUnits,
		pools:     pools,
		raised:    usecases.NewApplyCountTaskRaised(workUnits, pools, v.processed, catalogue, publisher, clock).WithUnitOfWork(v.uow),
		completed: usecases.NewApplyCountTaskCompleted(workUnits, pools, v.processed, clock).WithUnitOfWork(v.uow),
		release:   usecases.NewReleaseNextWork(pools, workUnits, publisher, clock),
	}
}

func countCatalogue() *pathcatalog.Catalogue {
	return pathcatalog.New([]pathcatalog.PathDefinition{{Id: "COUNT", MatchPrefix: "count"}})
}

func plainCountFixture() countFixture {
	return newCountFixture(processedVariant{processed: memory.NewProcessedEventRepo()}, countCatalogue())
}

func countRaised(eventId, taskId string) usecases.ApplyCountTaskRaisedRequest {
	return usecases.ApplyCountTaskRaisedRequest{
		EventId: eventId, OccurredAt: countDueAt, TaskId: taskId, SiteCode: "WH1", Bin: "BIN-1", Reason: "MANUAL", DueAt: countDueAt,
	}
}

func (f countFixture) apply(t *testing.T, req usecases.ApplyCountTaskRaisedRequest, want usecases.CountOutcome) {
	t.Helper()
	got, err := f.raised.Execute(context.Background(), req)
	if err != nil || got != want {
		t.Fatalf("raised = %s, %v; want %s", got, err, want)
	}
}

func (f countFixture) complete(t *testing.T, eventId, taskId string, want usecases.CountOutcome) {
	t.Helper()
	got, err := f.completed.Execute(context.Background(), usecases.ApplyCountTaskCompletedRequest{EventId: eventId, OccurredAt: countDueAt, TaskId: taskId})
	if err != nil || got != want {
		t.Fatalf("completed = %s, %v; want %s", got, err, want)
	}
}

func (f countFixture) unit(t *testing.T, id string) *workunit.WorkUnit {
	t.Helper()
	u, err := f.workUnits.FindById(context.Background(), id)
	if err != nil {
		t.Fatalf("FindById(%s): %v", id, err)
	}
	return u
}

func TestApplyCountTaskRaised_PlansOneUnitPerTask(t *testing.T) {
	f := plainCountFixture()
	f.apply(t, countRaised("e1", "ct-1"), usecases.CountPlanned)
	f.apply(t, countRaised("e1", "ct-1"), usecases.CountAlreadyProcessed)
	f.apply(t, countRaised("e2", "ct-1"), usecases.CountAlreadyPlanned)

	u := f.unit(t, "count-ct-1")
	if u.State() != workunit.Pending || u.PathId().String() != "COUNT" || !u.CPT().Time().Equal(countDueAt) || u.SiteId() != "WH1" || u.Reference() != "ct-1" {
		t.Fatalf("unit = %+v", u)
	}
	if _, err := f.release.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: u.PathId()}); err != nil {
		t.Fatalf("release: %v", err)
	}
	if got := f.unit(t, "count-ct-1").State(); got != workunit.Released {
		t.Fatalf("state = %s", got)
	}
}

// conflictingPools loses the first Save to a concurrent writer.
type conflictingPools struct {
	ports.WorkPoolRepo
	lost bool
}

func (r *conflictingPools) Save(ctx context.Context, pool *release.WorkPool) error {
	if !r.lost {
		r.lost = true
		return ports.ErrConcurrentModification
	}
	return r.WorkPoolRepo.Save(ctx, pool)
}

func TestApplyCountTaskRaised_RetriesAPoolConflict(t *testing.T) {
	f := plainCountFixture()
	pools := &conflictingPools{WorkPoolRepo: f.pools}
	f.raised = usecases.NewApplyCountTaskRaised(f.workUnits, pools, memory.NewProcessedEventRepo(), countCatalogue(),
		events.NewLogPublisher(nil), memory.FixedClock{At: countDueAt})
	f.apply(t, countRaised("e1", "ct-1"), usecases.CountPlanned)
	f.unit(t, "count-ct-1")
}

func TestApplyCountTaskRaised_RefusesABrokenEvent(t *testing.T) {
	cases := []struct {
		name string
		edit func(*usecases.ApplyCountTaskRaisedRequest)
		want error
	}{
		{"no bin", func(r *usecases.ApplyCountTaskRaisedRequest) { r.Bin = "" }, workunit.ErrInvalidCountWork},
		{"no site", func(r *usecases.ApplyCountTaskRaisedRequest) { r.SiteCode = " " }, usecases.ErrInvalidCountTask},
		{"no due_at", func(r *usecases.ApplyCountTaskRaisedRequest) { r.DueAt = time.Time{} }, usecases.ErrInvalidCountTask},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := plainCountFixture()
			req := countRaised("e1", "ct-1")
			tc.edit(&req)
			if _, err := f.raised.Execute(context.Background(), req); !errors.Is(err, tc.want) {
				t.Fatalf("err = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestApplyCountTaskRaised_RefusesAnUndeclaredCountPath(t *testing.T) {
	f := newCountFixture(processedVariant{processed: memory.NewProcessedEventRepo()}, pathcatalog.New(nil))
	if _, err := f.raised.Execute(context.Background(), countRaised("e1", "ct-1")); err == nil {
		t.Fatal("want an error")
	}
}

func TestApplyCountTaskCompleted_WithdrawsOnlyAPendingUnit(t *testing.T) {
	f := plainCountFixture()
	f.complete(t, "c0", "ct-unknown", usecases.CountUnknownTask)

	f.apply(t, countRaised("e1", "ct-1"), usecases.CountPlanned)
	f.complete(t, "c1", "ct-1", usecases.CountWithdrawn)
	f.complete(t, "c1", "ct-1", usecases.CountAlreadyProcessed)
	u := f.unit(t, "count-ct-1")
	if u.State() != workunit.Cancelled {
		t.Fatalf("state = %s", u.State())
	}
	pool, err := f.pools.FindByPathId(context.Background(), u.PathId())
	if err != nil || pool.BacklogDepth() != 0 {
		t.Fatalf("pool = %v, %v", pool, err)
	}
	f.complete(t, "c2", "ct-1", usecases.CountNotPending)

	if _, err := f.completed.Execute(context.Background(), usecases.ApplyCountTaskCompletedRequest{EventId: "c3"}); !errors.Is(err, workunit.ErrInvalidCountWork) {
		t.Fatalf("blank id: %v", err)
	}
}

func TestCountOutcomeNames(t *testing.T) {
	want := []string{"planned", "already_processed", "already_planned", "withdrawn", "unknown_task", "not_pending", "unknown"}
	for i, name := range want {
		if got := usecases.CountOutcome(i).String(); got != name {
			t.Fatalf("outcome %d = %q, want %q", i, got, name)
		}
	}
}

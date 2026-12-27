package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

type shortFixture struct {
	workUnits *memory.WorkUnitRepo
	pools     *memory.WorkPoolRepo
	path      shared.PathId
	uc        *usecases.ApplyPickShortReported
}

// newShortFixture enqueues one unit per request and releases all of them.
func newShortFixture(t *testing.T, reqs ...usecases.EnqueueWorkUnitRequest) shortFixture {
	t.Helper()
	ctx := context.Background()
	workUnits, pools := memory.NewWorkUnitRepo(), memory.NewWorkPoolRepo()
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)}
	path, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	enqueue := usecases.NewEnqueueWorkUnit(workUnits, pools, publisher, clock)
	release := usecases.NewReleaseNextWork(pools, workUnits, publisher, clock)
	for _, r := range reqs {
		r.PathId, r.CPT = path, shared.NewCPT(clock.At.Add(time.Hour))
		if _, err := enqueue.Execute(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	for range reqs {
		if _, err := release.Execute(ctx, usecases.ReleaseNextWorkRequest{PathId: path}); err != nil {
			t.Fatal(err)
		}
	}
	record := usecases.NewRecordCompletion(workUnits, pools, publisher, clock)
	return shortFixture{workUnits, pools, path,
		usecases.NewApplyPickShortReported(workUnits, record, memory.NewProcessedEventRepo())}
}

func (f shortFixture) wip(t *testing.T) int {
	t.Helper()
	pool, err := f.pools.FindByPathId(context.Background(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	return pool.WIP()
}

func line(id, ref string, lineNo int) usecases.EnqueueWorkUnitRequest {
	return usecases.EnqueueWorkUnitRequest{WorkUnitId: id, Reference: ref, LineNo: lineNo}
}

func TestApplyPickShortReported(t *testing.T) {
	req := func(id, ref string, lineNo int) usecases.ApplyPickShortReportedRequest {
		return usecases.ApplyPickShortReportedRequest{EventId: id, OrderRef: ref, LineNo: lineNo}
	}
	for _, tc := range []struct {
		name  string
		units []usecases.EnqueueWorkUnitRequest
		ref   string
		line  int
		want  usecases.PickShortOutcome
		wip   int
	}{
		{"matching line", []usecases.EnqueueWorkUnitRequest{line("o1-line-1", "o1", 1), line("o1-line-2", "o1", 2)}, "o1", 2, usecases.PickShortApplied, 1},
		{"no order ref", []usecases.EnqueueWorkUnitRequest{line("o1-line-1", "o1", 1)}, "", 1, usecases.PickShortUnmatched, 1},
		{"no line", []usecases.EnqueueWorkUnitRequest{line("u", "o1", 0)}, "o1", 0, usecases.PickShortUnmatched, 1},
		{"other order", []usecases.EnqueueWorkUnitRequest{line("o1-line-1", "o1", 1)}, "o2", 1, usecases.PickShortUnmatched, 1},
		{"ambiguous", []usecases.EnqueueWorkUnitRequest{line("a", "o1", 1), line("b", "o1", 1)}, "o1", 1, usecases.PickShortUnmatched, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShortFixture(t, tc.units...)
			got, err := f.uc.Execute(context.Background(), req("e1", tc.ref, tc.line))
			if err != nil || got != tc.want {
				t.Fatalf("Execute = %v, %v; want %v", got, err, tc.want)
			}
			if f.wip(t) != tc.wip {
				t.Fatalf("WIP = %d, want %d", f.wip(t), tc.wip)
			}
			again, err := f.uc.Execute(context.Background(), req("e1", tc.ref, tc.line))
			if err != nil || again != usecases.PickShortAlreadyProcessed || f.wip(t) != tc.wip {
				t.Fatalf("redelivery = %v, %v, WIP %d", again, err, f.wip(t))
			}
		})
	}
}

func TestApplyPickShortReported_EndsTheUnitShorted(t *testing.T) {
	f := newShortFixture(t, line("o1-line-1", "o1", 1))
	ctx := context.Background()
	if _, err := f.uc.Execute(ctx, usecases.ApplyPickShortReportedRequest{EventId: "e1", OrderRef: "o1", LineNo: 1}); err != nil {
		t.Fatal(err)
	}
	u, err := f.workUnits.FindById(ctx, "o1-line-1")
	if err != nil || u.State() != workunit.Shorted {
		t.Fatalf("unit %v, %v", u, err)
	}
	// A second, distinct report finds no released unit.
	got, err := f.uc.Execute(ctx, usecases.ApplyPickShortReportedRequest{EventId: "e2", OrderRef: "o1", LineNo: 1})
	if err != nil || got != usecases.PickShortUnmatched {
		t.Fatalf("second report = %v, %v", got, err)
	}
}

func TestApplyPickShortReported_ByWorkUnitId(t *testing.T) {
	transfer := usecases.EnqueueWorkUnitRequest{WorkUnitId: "t", Reference: "tr-1", WorkKind: workunit.WorkKindTransferPick}
	dispatch := usecases.EnqueueWorkUnitRequest{WorkUnitId: "d", Reference: "o1", LineNo: 1, WorkKind: workunit.WorkKindTransferDispatch}
	two := []usecases.EnqueueWorkUnitRequest{line("a", "o1", 1), line("b", "o1", 1)}
	one := []usecases.EnqueueWorkUnitRequest{line("a", "o1", 1)}
	for _, tc := range []struct {
		name  string
		units []usecases.EnqueueWorkUnitRequest
		id    string
		ref   string
		line  int
		want  usecases.PickShortOutcome
		short string
		wip   int
	}{
		{"id settles an ambiguous line", two, "b", "o1", 1, usecases.PickShortApplied, "b", 1},
		{"id without order line", one, "a", "", 0, usecases.PickShortApplied, "a", 0},
		{"transfer pick by id", []usecases.EnqueueWorkUnitRequest{transfer}, "t", "", 0, usecases.PickShortApplied, "t", 0},
		{"unknown id falls back to the line", one, "nope", "o1", 1, usecases.PickShortApplied, "a", 0},
		{"unknown id and no line", one, "nope", "", 0, usecases.PickShortUnmatched, "", 1},
		{"id of a non-pick unit does not fall back", []usecases.EnqueueWorkUnitRequest{dispatch, line("a", "o1", 1)}, "d", "o1", 1, usecases.PickShortUnmatched, "", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newShortFixture(t, tc.units...)
			ctx := context.Background()
			got, err := f.uc.Execute(ctx, usecases.ApplyPickShortReportedRequest{
				EventId: "e1", WorkUnitId: tc.id, OrderRef: tc.ref, LineNo: tc.line})
			if err != nil || got != tc.want || f.wip(t) != tc.wip {
				t.Fatalf("Execute = %v, %v, WIP %d; want %v, WIP %d", got, err, f.wip(t), tc.want, tc.wip)
			}
			if tc.short == "" {
				return
			}
			u, err := f.workUnits.FindById(ctx, tc.short)
			if err != nil || u.State() != workunit.Shorted {
				t.Fatalf("unit %v, %v", u, err)
			}
		})
	}
}

// A named unit that is no longer released must not free another unit's slot.
func TestApplyPickShortReported_NamedUnitAlreadyShortedDoesNotFallBack(t *testing.T) {
	f := newShortFixture(t, line("a", "o1", 1), line("b", "o1", 1))
	for i, want := range []usecases.PickShortOutcome{usecases.PickShortApplied, usecases.PickShortUnmatched} {
		got, err := f.uc.Execute(context.Background(), usecases.ApplyPickShortReportedRequest{
			EventId: []string{"e1", "e2"}[i], WorkUnitId: "a", OrderRef: "o1", LineNo: 1})
		if err != nil || got != want || f.wip(t) != 1 {
			t.Fatalf("report %d = %v, %v, WIP %d", i, got, err, f.wip(t))
		}
	}
}

func TestApplyPickShortReported_IdLookupErrorIsReturned(t *testing.T) {
	boom := errors.New("boom")
	uc := usecases.NewApplyPickShortReported(findIdErrRepo{memory.NewWorkUnitRepo(), boom}, nil, memory.NewProcessedEventRepo())
	_, err := uc.Execute(context.Background(), usecases.ApplyPickShortReportedRequest{EventId: "e", WorkUnitId: "a"})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

type findIdErrRepo struct {
	*memory.WorkUnitRepo
	err error
}

func (r findIdErrRepo) FindById(context.Context, string) (*workunit.WorkUnit, error) {
	return nil, r.err
}

// A lookup failure is returned, so the consumer retries.
func TestApplyPickShortReported_LookupErrorIsReturned(t *testing.T) {
	boom := errors.New("boom")
	uc := usecases.NewApplyPickShortReported(findRefErrRepo{memory.NewWorkUnitRepo(), boom}, nil, memory.NewProcessedEventRepo())
	_, err := uc.Execute(context.Background(), usecases.ApplyPickShortReportedRequest{EventId: "e", OrderRef: "o1", LineNo: 1})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

type findRefErrRepo struct {
	*memory.WorkUnitRepo
	err error
}

func (r findRefErrRepo) FindByReference(context.Context, string) ([]*workunit.WorkUnit, error) {
	return nil, r.err
}

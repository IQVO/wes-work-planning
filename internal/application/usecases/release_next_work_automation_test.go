package usecases_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0052: ReleaseNextWork refuses a pool bound to a held automation
// subsystem in enforce mode, lets it through (counting) in observe, and is
// byte-identical to today in off.

var asrsA1 = automation.Binding{Kind: automation.KindASRS, ID: "A1"}

type heldMetrics struct {
	mu                  sync.Mutex
	held, wouldHold     []automation.Reason
	observedCapacityHit int
}

func (m *heldMetrics) CapacityObserved(context.Context, automation.Binding) { m.observedCapacityHit++ }
func (m *heldMetrics) ReleaseHeld(_ context.Context, _ automation.Binding, r automation.Reason) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.held = append(m.held, r)
}
func (m *heldMetrics) ReleaseWouldHold(_ context.Context, _ automation.Binding, r automation.Reason) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.wouldHold = append(m.wouldHold, r)
}

// failingSnapshot is a source that must never be read (off mode) or that
// fails (store outage).
type failingSnapshot struct {
	err   error
	calls int
}

func (s *failingSnapshot) Snapshot(context.Context, []automation.Binding) ([]automation.Capacity, error) {
	s.calls++
	return nil, s.err
}

type automationReleaseFixture struct {
	f        fixture
	seq      *int
	capacity *memory.AutomationCapacityRepo
	metrics  *heldMetrics
	pathId   shared.PathId
	enqueue  *usecases.EnqueueWorkUnit
}

func newAutomationReleaseFixture(t *testing.T, bindings ...automation.Binding) automationReleaseFixture {
	t.Helper()
	f := newFixture()
	pathId, _ := shared.NewPathId("gtp-a")
	af := automationReleaseFixture{f: f, seq: new(int), capacity: memory.NewAutomationCapacityRepo(), metrics: &heldMetrics{}, pathId: pathId,
		enqueue: usecases.NewEnqueueWorkUnit(f.workUnits, f.pools, f.publisher, f.clock)}
	af.enqueueUnit(t, "wu-1")
	if len(bindings) > 0 {
		if _, err := usecases.NewConfigurePool(f.pools).Execute(context.Background(), usecases.ConfigurePoolRequest{
			PathId: pathId, Mode: release.ReleaseFed, WIPLimit: 5, AutomationBindings: &bindings,
		}); err != nil {
			t.Fatalf("configure pool: %v", err)
		}
	}
	return af
}

func (af automationReleaseFixture) enqueueUnit(t *testing.T, id string) {
	t.Helper()
	if _, err := af.enqueue.Execute(context.Background(), usecases.EnqueueWorkUnitRequest{
		WorkUnitId: id, PathId: af.pathId, CPT: shared.NewCPT(af.f.clock.Now().Add(time.Hour)), Reference: "ref-" + id,
	}); err != nil {
		t.Fatalf("enqueue %s: %v", id, err)
	}
}

func (af automationReleaseFixture) release(mode automation.Mode, factor float64) *usecases.ReleaseNextWork {
	uc := usecases.NewReleaseNextWork(af.f.pools, af.f.workUnits, af.f.publisher, af.f.clock)
	if mode == automation.ModeOff {
		return uc
	}
	return uc.WithAutomation(af.capacity, mode, automation.Config{OpenWorkFactor: factor}, af.metrics)
}

func (af automationReleaseFixture) report(t *testing.T, c automation.Capacity) {
	t.Helper()
	*af.seq++ // every report is measured one minute after the previous one
	c.MeasuredAt = af.f.clock.Now().Add(time.Duration(*af.seq) * time.Minute)
	if _, err := af.capacity.Upsert(context.Background(), c, "evt", af.f.clock.Now()); err != nil {
		t.Fatal(err)
	}
}

func (af automationReleaseFixture) unitState(t *testing.T, id string) workunit.State {
	t.Helper()
	u, err := af.f.workUnits.FindById(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return u.State()
}

func unavailableASRS() automation.Capacity {
	return automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusUnavailable}
}

func TestReleaseNextWork_Enforce_UnavailableRefusesAndWritesNothing(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	af.report(t, unavailableASRS())

	_, err := af.release(automation.ModeEnforce, 0).Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId})
	var held *release.AutomationHeldError
	if !errors.Is(err, release.ErrAutomationHeld) || !errors.As(err, &held) || held.Binding != asrsA1 || held.Reason != automation.ReasonUnavailable {
		t.Fatalf("err = %v, want ErrAutomationHeld for ASRS/A1 UNAVAILABLE", err)
	}
	if st := af.unitState(t, "wu-1"); st != workunit.Pending {
		t.Fatalf("unit state = %v, want it still Pending (nothing written)", st)
	}
	if len(af.metrics.held) != 1 || len(af.metrics.wouldHold) != 0 {
		t.Fatalf("held=%v wouldHold=%v, want one held", af.metrics.held, af.metrics.wouldHold)
	}
}

func TestReleaseNextWork_Enforce_ReleasesOnceTheSubsystemRecovers(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	af.report(t, unavailableASRS())
	uc := af.release(automation.ModeEnforce, 0)
	if _, err := uc.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); !errors.Is(err, release.ErrAutomationHeld) {
		t.Fatalf("err = %v, want held", err)
	}
	af.report(t, automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusAvailable, UnitsAvailable: 2})
	if _, err := uc.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatalf("release after recovery: %v", err)
	}
}

func TestReleaseNextWork_Observe_ReleasesAndCountsWouldHold(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	af.report(t, unavailableASRS())
	if _, err := af.release(automation.ModeObserve, 0).Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatalf("observe must release: %v", err)
	}
	if st := af.unitState(t, "wu-1"); st != workunit.Released {
		t.Fatalf("unit state = %v, want Released", st)
	}
	if len(af.metrics.wouldHold) != 1 || af.metrics.wouldHold[0] != automation.ReasonUnavailable || len(af.metrics.held) != 0 {
		t.Fatalf("wouldHold=%v held=%v, want one would-hold UNAVAILABLE", af.metrics.wouldHold, af.metrics.held)
	}
}

func TestReleaseNextWork_Off_NeverReadsTheCapacity(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	src := &failingSnapshot{err: errors.New("must not be read")}
	uc := usecases.NewReleaseNextWork(af.f.pools, af.f.workUnits, af.f.publisher, af.f.clock).
		WithAutomation(src, automation.ModeOff, automation.Config{}, af.metrics)
	if _, err := uc.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatalf("off must release as today: %v", err)
	}
	if src.calls != 0 {
		t.Fatalf("off read the capacity source %d times, want 0", src.calls)
	}
}

func TestReleaseNextWork_PoolWithoutBindingsIsNeverHeld(t *testing.T) {
	af := newAutomationReleaseFixture(t) // no bindings
	af.report(t, unavailableASRS())
	if _, err := af.release(automation.ModeEnforce, 1).Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatalf("enforce without bindings must release: %v", err)
	}
}

func TestReleaseNextWork_UnknownSubsystemFailsOpen(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1) // no snapshot ever received
	if _, err := af.release(automation.ModeEnforce, 1).Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatalf("an unknown subsystem must release (fail open): %v", err)
	}
}

func TestReleaseNextWork_EmptyPoolAnswersEmptyBeforeAutomation(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	af.report(t, unavailableASRS())
	uc := af.release(automation.ModeObserve, 0)
	if _, err := uc.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatal(err)
	}
	enforce := af.release(automation.ModeEnforce, 0)
	if _, err := enforce.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); !errors.Is(err, release.ErrEmptyPool) {
		t.Fatalf("err = %v, want ErrEmptyPool (the pool has nothing pending)", err)
	}
}

func TestReleaseNextWork_Enforce_SaturationNeedsTheFactor(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	af.report(t, automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusAvailable, UnitsAvailable: 2, OpenWork: 9})
	if _, err := af.release(automation.ModeEnforce, 0).Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); err != nil {
		t.Fatalf("factor 0 must not hold on saturation: %v", err)
	}
	af.enqueueUnit(t, "wu-2")
	_, err := af.release(automation.ModeEnforce, 2).Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId})
	var held *release.AutomationHeldError
	if !errors.As(err, &held) || held.Reason != automation.ReasonSaturated {
		t.Fatalf("err = %v, want held SATURATED at factor 2 (9 > 2*2)", err)
	}
}

func TestReleaseNextWork_Enforce_HeldWinsOverTheWIPLimit(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	af.report(t, unavailableASRS())
	uc := af.release(automation.ModeEnforce, 0)
	if _, err := uc.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); !errors.Is(err, release.ErrAutomationHeld) {
		t.Fatalf("err = %v, want held", err)
	}
}

func TestReleaseNextWork_SnapshotErrorIsReturned(t *testing.T) {
	af := newAutomationReleaseFixture(t, asrsA1)
	boom := errors.New("store down")
	uc := usecases.NewReleaseNextWork(af.f.pools, af.f.workUnits, af.f.publisher, af.f.clock).
		WithAutomation(&failingSnapshot{err: boom}, automation.ModeEnforce, automation.Config{}, nil)
	if _, err := uc.Execute(context.Background(), usecases.ReleaseNextWorkRequest{PathId: af.pathId}); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the store error (a store outage is not 'unknown')", err)
	}
	if st := af.unitState(t, "wu-1"); st != workunit.Pending {
		t.Fatalf("unit state = %v, want Pending", st)
	}
}

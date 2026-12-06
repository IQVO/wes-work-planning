package usecases_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// ADR-0057: wes-work-planning samples its own pools and raises the flow
// alarms itself, edge-triggered, with no external caller.

type stepClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stepClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *stepClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// flowCatalogue recognises the PACK and PICK families only (RELOCATE is
// deactivated in these tests).
var flowCatalogue = pathcatalog.New([]pathcatalog.PathDefinition{
	{Id: "PACK", MatchPrefix: "pack"},
	{Id: "PICK", MatchPrefix: "pick"},
})

type failingPaths struct{}

func (failingPaths) PathIds(context.Context) ([]shared.PathId, error) {
	return nil, errors.New("work_pools unreachable")
}

type recordingSamplerMetrics struct {
	raised []string
	failed []string
}

func (m *recordingSamplerMetrics) SignalRaised(_ context.Context, pathId shared.PathId, signal string) {
	m.raised = append(m.raised, pathId.String()+":"+signal)
}

func (m *recordingSamplerMetrics) PathFailed(_ context.Context, pathId string) {
	m.failed = append(m.failed, pathId)
}

type samplerFixture struct {
	pools     *memory.WorkPoolRepo
	latches   *memory.FlowSignalLatchRepo
	publisher *recordingPublisher
	clock     *stepClock
	metrics   *recordingSamplerMetrics
}

type recordingPublisher struct {
	mu     sync.Mutex
	events []shared.DomainEvent
	err    error
	// failPath, when set, fails only the publishes of that path's events.
	failPath string
}

func (p *recordingPublisher) Publish(_ context.Context, events ...shared.DomainEvent) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	if p.failPath != "" && strings.Contains(fmt.Sprintf("%v", events[0]), p.failPath) {
		return errors.New("outbox insert failed for " + p.failPath)
	}
	p.events = append(p.events, events...)
	return nil
}

func (p *recordingPublisher) names() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, 0, len(p.events))
	for _, e := range p.events {
		out = append(out, e.EventName())
	}
	return out
}

func newSamplerFixture() samplerFixture {
	return samplerFixture{
		pools:     memory.NewWorkPoolRepo(),
		latches:   memory.NewFlowSignalLatchRepo(),
		publisher: &recordingPublisher{},
		clock:     &stepClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)},
		metrics:   &recordingSamplerMetrics{},
	}
}

func (f samplerFixture) sampler() *usecases.SampleFlowSignals {
	return usecases.NewSampleFlowSignals(f.pools, flowCatalogue, f.pools, f.latches, f.publisher, f.clock,
		flowsignal.NewPolicy(30*time.Second, 0)).WithMetrics(f.metrics)
}

// seedPool saves a pool on raw with backlog pending units, released of them released.
func (f samplerFixture) seedPool(t *testing.T, raw string, mode release.FeedMode, wipLimit, alarm, backlog, released int) {
	t.Helper()
	pathId, err := shared.NewPathId(raw)
	if err != nil {
		t.Fatal(err)
	}
	pool := release.NewWorkPool(pathId, mode, wipLimit, alarm)
	if existing, err := f.pools.FindByPathId(context.Background(), pathId); err == nil {
		pool.SetVersion(existing.Version()) // re-seed replaces the stored pool
	}
	cpt := shared.NewCPT(f.clock.Now().Add(time.Hour))
	for i := 0; i < backlog; i++ {
		if err := pool.Enqueue(raw+"-wu-"+string(rune('a'+i)), cpt); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
	for i := 0; i < released; i++ {
		if _, err := pool.ReleaseNext(); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	if err := f.pools.Save(context.Background(), pool); err != nil {
		t.Fatalf("save: %v", err)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestSampleFlowSignals_RaisesAlarmsWithNoExternalCaller(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)      // over alarm, flow-fed
	f.seedPool(t, "pick-b", release.ReleaseFed, 1, 10, 3, 1)  // WIP limit reached with backlog
	f.seedPool(t, "pick-c", release.ReleaseFed, 10, 10, 1, 0) // healthy

	pass, err := f.sampler().Execute(context.Background())
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	want := []string{"BacklogThresholdBreached", "PathThrottled", "LaborReassignmentFlagged"}
	if got := f.publisher.names(); !equalStrings(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}
	if pass != (usecases.FlowSamplePass{Sampled: 3, Raised: 3}) {
		t.Fatalf("pass = %+v", pass)
	}
	if !equalStrings(f.metrics.raised, []string{"pack-a:BacklogThresholdBreached", "pack-a:PathThrottled", "pick-b:LaborReassignmentFlagged"}) {
		t.Fatalf("metrics = %v", f.metrics.raised)
	}
}

func TestSampleFlowSignals_SustainedBreachRaisesOnce_ClearRearms(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	uc := f.sampler()
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if _, err := uc.Execute(ctx); err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
		f.clock.advance(30 * time.Second)
	}
	if got := f.publisher.names(); len(got) != 2 {
		t.Fatalf("a sustained breach over 5 ticks published %v, want one BacklogThresholdBreached + one PathThrottled", got)
	}

	// The breach clears (alarm threshold raised above the backlog), then returns.
	f.seedPool(t, "pack-a", release.FlowFed, 0, 100, 0, 0)
	if _, err := uc.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	f.clock.advance(30 * time.Second)
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	if _, err := uc.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	if got := f.publisher.names(); len(got) != 4 {
		t.Fatalf("after clear and re-breach published %v, want 4 events", got)
	}
}

func TestSampleFlowSignals_ReassertWindowRaisesAgain(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pick-b", release.ReleaseFed, 1, 10, 3, 1)
	uc := usecases.NewSampleFlowSignals(f.pools, flowCatalogue, f.pools, f.latches, f.publisher, f.clock,
		flowsignal.NewPolicy(30*time.Second, 2*time.Minute))
	ctx := context.Background()
	for i := 0; i < 5; i++ { // t = 0, 30s, 60s, 90s, 120s
		if _, err := uc.Execute(ctx); err != nil {
			t.Fatal(err)
		}
		f.clock.advance(30 * time.Second)
	}
	if got := f.publisher.names(); !equalStrings(got, []string{"LaborReassignmentFlagged", "LaborReassignmentFlagged"}) {
		t.Fatalf("published %v, want the rising edge plus one reassert at 2m", got)
	}
}

// A path sampled less than half an interval ago (by another replica) is skipped.
func TestSampleFlowSignals_NotDueIsSkipped(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	uc := f.sampler()
	if _, err := uc.Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.clock.advance(10 * time.Second)
	pass, err := uc.Execute(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pass != (usecases.FlowSamplePass{Skipped: 1}) {
		t.Fatalf("pass = %+v, want one skipped path", pass)
	}
}

// A path another replica is sampling right now (claim refused) is skipped and
// publishes nothing.
func TestSampleFlowSignals_ClaimedElsewhereIsSkipped(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	pathId, _ := shared.NewPathId("pack-a")
	unhold := f.latches.HoldForTest(pathId)
	pass, err := f.sampler().Execute(context.Background())
	unhold()
	if err != nil {
		t.Fatal(err)
	}
	if pass != (usecases.FlowSamplePass{Skipped: 1}) || len(f.publisher.names()) != 0 {
		t.Fatalf("pass = %+v, events %v; want skipped and nothing published", pass, f.publisher.names())
	}
}

// A pooled path whose family the catalogue no longer recognises is skipped;
// one failing path does not stop the others.
func TestSampleFlowSignals_DeactivatedSkipped_FailureIsolated(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	f.seedPool(t, "pick-b", release.ReleaseFed, 1, 10, 3, 1)
	f.seedPool(t, "relocate-a", release.FlowFed, 0, 1, 3, 0)
	f.publisher.failPath = "pack-a"
	pass, err := f.sampler().Execute(context.Background())
	if err == nil || !strings.Contains(err.Error(), "pack-a") {
		t.Fatalf("err = %v, want the pack-a failure", err)
	}
	if pass != (usecases.FlowSamplePass{Sampled: 1, Skipped: 1, Failed: 1, Raised: 1}) {
		t.Fatalf("pass = %+v", pass)
	}
	if got := f.publisher.names(); !equalStrings(got, []string{"LaborReassignmentFlagged"}) {
		t.Fatalf("published %v, want pick-b's alarm only", got)
	}
	if !equalStrings(f.metrics.failed, []string{"pack-a"}) {
		t.Fatalf("failed metrics = %v", f.metrics.failed)
	}
}

func TestSampleFlowSignals_ListingFailureFailsThePass(t *testing.T) {
	f := newSamplerFixture()
	uc := usecases.NewSampleFlowSignals(failingPaths{}, flowCatalogue, f.pools, f.latches, f.publisher, f.clock, flowsignal.NewPolicy(time.Second, 0))
	if _, err := uc.Execute(context.Background()); err == nil {
		t.Fatal("a listing failure must fail the pass")
	}
}

// A failed publish keeps the latch unraised, so the next pass raises again
// (at-least-once, never lost).
func TestSampleFlowSignals_PublishFailureKeepsLatchArmed(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	f.publisher.err = errors.New("outbox down")
	uc := f.sampler()
	pass, err := uc.Execute(context.Background())
	if err == nil || pass.Failed != 1 || pass.Raised != 0 {
		t.Fatalf("pass = %+v, err = %v; want one failure", pass, err)
	}
	f.publisher.err = nil
	f.clock.advance(30 * time.Second)
	if _, err := uc.Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.publisher.names(); len(got) != 2 {
		t.Fatalf("published %v after recovery, want the two alarms", got)
	}
}

// Shutdown: a cancelled context stops the pass before the next path.
func TestSampleFlowSignals_CancelledContextStopsBetweenPaths(t *testing.T) {
	f := newSamplerFixture()
	f.seedPool(t, "pack-a", release.FlowFed, 0, 1, 3, 0)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pass, err := f.sampler().Execute(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if pass != (usecases.FlowSamplePass{}) || len(f.publisher.names()) != 0 {
		t.Fatalf("pass = %+v, events %v; want nothing sampled", pass, f.publisher.names())
	}
}

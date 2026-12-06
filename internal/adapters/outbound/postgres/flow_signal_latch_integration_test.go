//go:build integration

package postgres_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	outboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// ADR-0057 against a real Postgres: the latch row claim is exclusive across
// transactions (SKIP LOCKED), and two replicas sampling the same database
// concurrently commit each rising edge exactly once to the outbox.

// sharedClock is one wall clock both "replicas" read.
type sharedClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *sharedClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *sharedClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

var flowFamilies = pathcatalog.New([]pathcatalog.PathDefinition{
	{Id: "PACK", MatchPrefix: "pack"},
	{Id: "PICK", MatchPrefix: "pick"},
})

// concurrentIDs is an IDGenerator safe for concurrent replicas.
func concurrentIDs() outboundkafka.IDGenerator {
	var n atomic.Int64
	return func() string { return "evt-" + itoa(int(n.Add(1))) }
}

func seedFlowPool(t *testing.T, pool *pgxpool.Pool, raw string, mode release.FeedMode, wipLimit, alarm, backlog int) {
	t.Helper()
	pathId := mustPath(t, raw)
	wp := release.NewWorkPool(pathId, mode, wipLimit, alarm)
	for i := 0; i < backlog; i++ {
		if err := wp.Enqueue(raw+"-wu-"+itoa(i), shared.NewCPT(time.Date(2026, 12, 6, 18, 0, 0, 0, time.UTC))); err != nil {
			t.Fatal(err)
		}
	}
	if err := postgres.NewWorkPoolRepo(pool).Save(context.Background(), wp); err != nil {
		t.Fatalf("save pool: %v", err)
	}
}

// replica wires the sampler exactly like cmd/wes over its OWN pgx pool.
func replica(t *testing.T, dsn string, clock *sharedClock) *usecases.SampleFlowSignals {
	t.Helper()
	pool, err := postgres.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	ids := concurrentIDs()
	integration := outboundkafka.NewPublisherWithWriter(noopWriter{}, postgres.NewWorkUnitRepo(pool), nil, ids)
	analytics := outboundkafka.NewAnalyticsPublisherWithWriter(noopWriter{}, ids).WithWorkUnits(postgres.NewWorkUnitRepo(pool))
	pools := postgres.NewWorkPoolRepo(pool)
	return usecases.NewSampleFlowSignals(pools, flowFamilies, pools, postgres.NewFlowSignalLatchRepo(pool),
		postgres.NewOutboxPublisher(pool, integration, analytics), clock, flowsignal.NewPolicy(30*time.Second, 0)).
		WithUnitOfWork(postgres.NewUnitOfWork(pool))
}

func alarmRows(t *testing.T, pool *pgxpool.Pool, name string) int {
	t.Helper()
	return countOutbox(t, pool, "topic = 'warehouse.work-planning.events' AND event_type LIKE '%"+name+"'")
}

func TestFlowSignalLatchRepo_ClaimIsExclusiveAcrossTransactions(t *testing.T) {
	pool := outboxDB(t)
	ctx := context.Background()
	repo := postgres.NewFlowSignalLatchRepo(pool)
	uow := postgres.NewUnitOfWork(pool)
	pathId := mustPath(t, "pack-a")
	at := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	holding := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = uow.Execute(ctx, func(ctx context.Context) error {
			latches, claimed, err := repo.ClaimForSampling(ctx, pathId)
			if err != nil || !claimed {
				t.Errorf("first claim = %v, %v; want claimed", claimed, err)
				close(holding)
				return err
			}
			latches.Observe(flowsignal.Observation{BacklogBreached: true}, at, flowsignal.NewPolicy(time.Minute, 0))
			if err := repo.Save(ctx, latches); err != nil {
				t.Errorf("save: %v", err)
			}
			close(holding)
			time.Sleep(300 * time.Millisecond) // hold the row lock
			return nil
		})
	}()
	<-holding
	start := time.Now()
	if err := uow.Execute(ctx, func(ctx context.Context) error {
		_, claimed, err := repo.ClaimForSampling(ctx, pathId)
		if claimed {
			t.Error("a second transaction must not claim a held row")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if waited := time.Since(start); waited > 200*time.Millisecond {
		t.Errorf("the refused claim waited %v for the holder; SKIP LOCKED must not wait", waited)
	}
	<-done

	if err := uow.Execute(ctx, func(ctx context.Context) error {
		latches, claimed, err := repo.ClaimForSampling(ctx, pathId)
		if err != nil || !claimed {
			t.Fatalf("claim after commit = %v, %v", claimed, err)
		}
		if !latches.SampledAt().Equal(at) || !latches.Latch(flowsignal.BacklogBreached).RaisedAt().Equal(at) ||
			latches.Latch(flowsignal.UpstreamThrottled).Active() || latches.Latch(flowsignal.LaborReassignment).Active() {
			t.Fatalf("round-tripped latches = sampled %v, backlog %+v", latches.SampledAt(), latches.Latch(flowsignal.BacklogBreached))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// Two replicas tick concurrently for ten intervals over a sustained breach on
// a flow-fed path and a saturated release-fed path: each alarm reaches the
// outbox exactly once. Then the flow-fed breach clears and returns: one more.
func TestSampleFlowSignals_TwoReplicasNeverDoubleEmit(t *testing.T) {
	pool := outboxDB(t)
	dsn := sharedDSN // outboxDB already emptied the shared migrated database
	seedFlowPool(t, pool, "pack-a", release.FlowFed, 0, 1, 3)
	seedFlowPool(t, pool, "pick-b", release.ReleaseFed, 0, 10, 2) // WIP limit 0 reached, backlog 2
	clock := &sharedClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}
	a := replica(t, dsn, clock)
	b := replica(t, dsn, clock)
	ctx := context.Background()

	for tick := 0; tick < 10; tick++ {
		var wg sync.WaitGroup
		for _, r := range []*usecases.SampleFlowSignals{a, b} {
			wg.Add(1)
			go func(r *usecases.SampleFlowSignals) {
				defer wg.Done()
				if _, err := r.Execute(ctx); err != nil {
					t.Errorf("tick %d: %v", tick, err)
				}
			}(r)
		}
		wg.Wait()
		clock.advance(30 * time.Second)
	}
	for name, want := range map[string]int{"BacklogThresholdBreached": 1, "PathThrottled": 1, "LaborReassignmentFlagged": 1} {
		if got := alarmRows(t, pool, name); got != want {
			t.Fatalf("%s outbox rows = %d, want %d", name, got, want)
		}
	}

	// Clear (alarm threshold above the backlog), sample, re-breach, sample.
	if _, err := pool.Exec(ctx, `UPDATE work_pools SET alarm_threshold = 100 WHERE path_id = 'pack-a'`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	clock.advance(30 * time.Second)
	if _, err := pool.Exec(ctx, `UPDATE work_pools SET alarm_threshold = 1 WHERE path_id = 'pack-a'`); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	if got := alarmRows(t, pool, "BacklogThresholdBreached"); got != 2 {
		t.Fatalf("after clear and re-breach BacklogThresholdBreached rows = %d, want 2", got)
	}
}

package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// ADR-0055 (command-query separation): the peek queries compute the same
// read model as SampleBacklog / RebalanceDecision but publish nothing.
// Each test arranges a pool on which the COMMAND use case DOES publish,
// runs the query first and asserts the recording publisher stayed empty,
// then runs the command to prove the answer is identical and the event
// path is still live (so "zero events" is not a vacuous pass).

// savePool enqueues backlog units on a fresh pool, releases released of
// them, and saves it.
func savePool(t *testing.T, f fixture, mode release.FeedMode, wipLimit, alarm, backlog, released int) shared.PathId {
	t.Helper()
	pathId, _ := shared.NewPathId("pick-a")
	pool := release.NewWorkPool(pathId, mode, wipLimit, alarm)
	cpt := shared.NewCPT(f.clock.Now().Add(time.Hour))
	for i := 0; i < backlog; i++ {
		if err := pool.Enqueue("wu-"+string(rune('a'+i)), cpt); err != nil {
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
	return pathId
}

func TestPeekBacklogTelemetry_OverThreshold_PublishesNothing(t *testing.T) {
	f := newFixture()
	pathId := savePool(t, f, release.FlowFed, 0, 1, 2, 0)
	ctx := context.Background()

	peek, err := usecases.NewPeekBacklogTelemetry(f.pools).Execute(ctx, usecases.PeekBacklogTelemetryRequest{PathId: pathId})
	if err != nil {
		t.Fatalf("peek: %v", err)
	}
	if n := len(f.publisher.Events()); n != 0 {
		t.Fatalf("peek published %d events, want 0", n)
	}
	want := usecases.BacklogSnapshot{PathId: pathId, BacklogDepth: 2, WIP: 0, Mode: "FlowFed", OverAlarmThreshold: true}
	if peek != want {
		t.Fatalf("peek = %+v, want %+v", peek, want)
	}

	cmd, err := usecases.NewSampleBacklog(f.pools, f.publisher, f.clock).Execute(ctx, usecases.SampleBacklogRequest{PathId: pathId})
	if err != nil {
		t.Fatalf("command: %v", err)
	}
	if cmd != peek {
		t.Fatalf("command %+v and peek %+v disagree", cmd, peek)
	}
	if n := len(f.publisher.Events()); n != 1 {
		t.Fatalf("command published %d events, want 1 (the event path must stay live)", n)
	}
}

func TestPeekBacklogTelemetry_ReleaseFedUnderThreshold(t *testing.T) {
	f := newFixture()
	pathId := savePool(t, f, release.ReleaseFed, 5, 3, 2, 1)

	got, err := usecases.NewPeekBacklogTelemetry(f.pools).Execute(context.Background(), usecases.PeekBacklogTelemetryRequest{PathId: pathId})
	if err != nil {
		t.Fatalf("peek: %v", err)
	}
	want := usecases.BacklogSnapshot{PathId: pathId, BacklogDepth: 1, WIP: 1, Mode: "ReleaseFed", OverAlarmThreshold: false}
	if got != want {
		t.Fatalf("peek = %+v, want %+v", got, want)
	}
}

// rebalancePeekCase is one row of TestPeekRebalanceRecommendation.
type rebalancePeekCase struct {
	name                      string
	mode                      release.FeedMode
	wipLimit, alarm           int
	backlog, released         int
	wantAction                usecases.RebalanceAction
	wantCommandEvents         int
	wantBacklogDepth, wantWIP int
}

func TestPeekRebalanceRecommendation_MatchesCommandAndPublishesNothing(t *testing.T) {
	cases := []rebalancePeekCase{
		{"flow-fed over threshold throttles", release.FlowFed, 0, 1, 2, 0, usecases.ThrottleUpstream, 1, 2, 0},
		{"flow-fed at threshold is fine", release.FlowFed, 0, 2, 2, 0, usecases.NoActionNeeded, 0, 2, 0},
		{"release-fed saturated reassigns labor", release.ReleaseFed, 1, 0, 2, 1, usecases.ReassignLabor, 1, 1, 1},
		{"release-fed saturated, empty backlog", release.ReleaseFed, 1, 0, 1, 1, usecases.NoActionNeeded, 0, 0, 1},
		{"release-fed below WIP limit", release.ReleaseFed, 3, 0, 2, 1, usecases.NoActionNeeded, 0, 1, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture()
			pathId := savePool(t, f, tc.mode, tc.wipLimit, tc.alarm, tc.backlog, tc.released)
			ctx := context.Background()

			peek, err := usecases.NewPeekRebalanceRecommendation(f.pools).Execute(ctx, usecases.PeekRebalanceRecommendationRequest{PathId: pathId})
			if err != nil {
				t.Fatalf("peek: %v", err)
			}
			if n := len(f.publisher.Events()); n != 0 {
				t.Fatalf("peek published %d events, want 0", n)
			}
			want := usecases.RebalanceRecommendation{PathId: pathId, Action: tc.wantAction, BacklogDepth: tc.wantBacklogDepth, WIP: tc.wantWIP}
			if peek != want {
				t.Fatalf("peek = %+v, want %+v", peek, want)
			}

			cmd, err := usecases.NewRebalanceDecision(f.pools, f.publisher, f.clock).Execute(ctx, usecases.RebalanceDecisionRequest{PathId: pathId})
			if err != nil {
				t.Fatalf("command: %v", err)
			}
			if cmd != peek {
				t.Fatalf("command %+v and peek %+v disagree", cmd, peek)
			}
			if n := len(f.publisher.Events()); n != tc.wantCommandEvents {
				t.Fatalf("command published %d events, want %d", n, tc.wantCommandEvents)
			}
		})
	}
}

// missingPools is a WorkPoolRepo whose lookup always fails.
type missingPools struct{ ports.WorkPoolRepo }

var errNoPool = errors.New("no pool")

func (missingPools) FindByPathId(context.Context, shared.PathId) (*release.WorkPool, error) {
	return nil, errNoPool
}

func TestPeekQueries_PropagateLookupError(t *testing.T) {
	pathId, _ := shared.NewPathId("pick-a")
	ctx := context.Background()
	if _, err := usecases.NewPeekBacklogTelemetry(missingPools{}).Execute(ctx, usecases.PeekBacklogTelemetryRequest{PathId: pathId}); !errors.Is(err, errNoPool) {
		t.Fatalf("peek telemetry err = %v, want %v", err, errNoPool)
	}
	if _, err := usecases.NewPeekRebalanceRecommendation(missingPools{}).Execute(ctx, usecases.PeekRebalanceRecommendationRequest{PathId: pathId}); !errors.Is(err, errNoPool) {
		t.Fatalf("peek rebalance err = %v, want %v", err, errNoPool)
	}
}

// TestCommandUseCases_PeekSharesTheRepository pins the composition-root
// shortcut: SampleBacklog.Peek / RebalanceDecision.Peek return queries over
// the SAME pool repository, so an adapter needs no extra wiring.
func TestCommandUseCases_PeekSharesTheRepository(t *testing.T) {
	f := newFixture()
	pathId := savePool(t, f, release.FlowFed, 0, 1, 2, 0)
	ctx := context.Background()

	snap, err := usecases.NewSampleBacklog(f.pools, f.publisher, f.clock).Peek().Execute(ctx, usecases.PeekBacklogTelemetryRequest{PathId: pathId})
	if err != nil || snap.BacklogDepth != 2 {
		t.Fatalf("SampleBacklog.Peek = %+v, %v; want depth 2", snap, err)
	}
	rec, err := usecases.NewRebalanceDecision(f.pools, f.publisher, f.clock).Peek().Execute(ctx, usecases.PeekRebalanceRecommendationRequest{PathId: pathId})
	if err != nil || rec.Action != usecases.ThrottleUpstream {
		t.Fatalf("RebalanceDecision.Peek = %+v, %v; want ThrottleUpstream", rec, err)
	}
	if n := len(f.publisher.Events()); n != 0 {
		t.Fatalf("Peek() queries published %d events, want 0", n)
	}
}

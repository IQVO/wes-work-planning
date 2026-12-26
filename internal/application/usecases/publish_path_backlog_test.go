package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var errBacklog = errors.New("boom")

var backlogNow = time.Date(2026, 8, 21, 8, 0, 0, 0, time.UTC)

type backlogClock struct{}

func (backlogClock) Now() time.Time { return backlogNow }

// fakeBacklogRepo fails the step named in fail and records what was saved.
type fakeBacklogRepo struct {
	fail     string
	held     bool
	last     shared.PathBacklogPublication
	backlog  shared.PathBacklog
	saved    []shared.PathBacklogPublication
	from, to time.Time
}

func (r *fakeBacklogRepo) err(step string) error {
	if r.fail == step {
		return errBacklog
	}
	return nil
}

func (r *fakeBacklogRepo) Keys(context.Context) ([]shared.PathBacklogKey, error) {
	pathId, _ := shared.NewPathId("pick-a")
	return []shared.PathBacklogKey{{SiteId: "site-1", PathId: pathId}}, r.err("keys")
}

func (r *fakeBacklogRepo) SitelessOpenUnits(context.Context) (int, error) {
	return 3, r.err("siteless")
}

func (r *fakeBacklogRepo) Claim(context.Context, shared.PathBacklogKey) (shared.PathBacklogPublication, bool, error) {
	return r.last, !r.held, r.err("claim")
}

func (r *fakeBacklogRepo) Backlog(_ context.Context, _ shared.PathBacklogKey, from, to time.Time) (shared.PathBacklog, error) {
	r.from, r.to = from, to
	return r.backlog, r.err("backlog")
}

func (r *fakeBacklogRepo) Save(_ context.Context, _ shared.PathBacklogKey, p shared.PathBacklogPublication) error {
	r.saved = append(r.saved, p)
	return r.err("save")
}

type backlogPublisherFake struct {
	err    error
	events []shared.DomainEvent
}

func (p *backlogPublisherFake) Publish(_ context.Context, events ...shared.DomainEvent) error {
	p.events = append(p.events, events...)
	return p.err
}

type backlogMetricsFake struct{ siteless, failed int }

func (m *backlogMetricsFake) SitelessUnits(_ context.Context, n int) { m.siteless = n }
func (m *backlogMetricsFake) PublishFailed(context.Context)          { m.failed++ }

func openBacklog() shared.PathBacklog {
	return shared.PathBacklog{CompletedUnits: 2, Buckets: []shared.BacklogBucket{{CutoffAt: backlogNow, PendingUnits: 1}}}
}

func TestPublishPathBacklog_Execute(t *testing.T) {
	recently := backlogNow.Add(-10 * time.Second)
	due := backlogNow.Add(-55 * time.Second)
	tests := []struct {
		name        string
		repo        fakeBacklogRepo
		publishErr  error
		wantPass    usecases.PathBacklogPass
		wantErr     bool
		wantVersion int64
	}{
		{name: "first snapshot", repo: fakeBacklogRepo{backlog: openBacklog()},
			wantPass: usecases.PathBacklogPass{Published: 1}, wantVersion: 1},
		{name: "a slightly early tick is still due", repo: fakeBacklogRepo{backlog: openBacklog(), last: shared.PathBacklogPublication{Version: 4, ObservedAt: due, Open: true}},
			wantPass: usecases.PathBacklogPass{Published: 1}, wantVersion: 5},
		{name: "another replica just published", repo: fakeBacklogRepo{backlog: openBacklog(), last: shared.PathBacklogPublication{Version: 4, ObservedAt: recently, Open: true}},
			wantPass: usecases.PathBacklogPass{Skipped: 1}},
		{name: "held by another replica", repo: fakeBacklogRepo{held: true, backlog: openBacklog()},
			wantPass: usecases.PathBacklogPass{Skipped: 1}},
		{name: "already drained", repo: fakeBacklogRepo{last: shared.PathBacklogPublication{Version: 4, ObservedAt: due}},
			wantPass: usecases.PathBacklogPass{Skipped: 1}},
		{name: "keys fail", repo: fakeBacklogRepo{fail: "keys"}, wantErr: true},
		{name: "site-less count fails", repo: fakeBacklogRepo{fail: "siteless"}, wantErr: true},
		{name: "claim fails", repo: fakeBacklogRepo{fail: "claim"}, wantErr: true, wantPass: usecases.PathBacklogPass{Failed: 1}},
		{name: "read fails", repo: fakeBacklogRepo{fail: "backlog"}, wantErr: true, wantPass: usecases.PathBacklogPass{Failed: 1}},
		{name: "save fails", repo: fakeBacklogRepo{fail: "save", backlog: openBacklog()}, wantErr: true,
			wantPass: usecases.PathBacklogPass{Failed: 1}, wantVersion: 1},
		{name: "publish fails", repo: fakeBacklogRepo{backlog: openBacklog()}, publishErr: errBacklog, wantErr: true,
			wantPass: usecases.PathBacklogPass{Failed: 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := tc.repo
			publisher := &backlogPublisherFake{err: tc.publishErr}
			metrics := &backlogMetricsFake{}
			uc := usecases.NewPublishPathBacklog(&repo, publisher, backlogClock{}, time.Minute, 30*time.Minute).
				WithUnitOfWork(nil).WithMetrics(metrics)

			pass, err := uc.Execute(context.Background())
			if (err != nil) != tc.wantErr || pass != tc.wantPass {
				t.Fatalf("pass = %+v, err = %v", pass, err)
			}
			if metrics.failed != tc.wantPass.Failed {
				t.Errorf("failures recorded = %d", metrics.failed)
			}
			var version int64
			if len(repo.saved) > 0 {
				version = repo.saved[0].Version
			}
			if version != tc.wantVersion {
				t.Errorf("saved version = %d, want %d", version, tc.wantVersion)
			}
		})
	}
}

func TestPublishPathBacklog_SnapshotCarriesWindowAndSiteless(t *testing.T) {
	repo := &fakeBacklogRepo{backlog: openBacklog()}
	publisher := &backlogPublisherFake{}
	metrics := &backlogMetricsFake{}
	uc := usecases.NewPublishPathBacklog(repo, publisher, backlogClock{}, time.Minute, 30*time.Minute).WithMetrics(metrics)
	if _, err := uc.Execute(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !repo.from.Equal(backlogNow.Add(-30*time.Minute)) || !repo.to.Equal(backlogNow) || metrics.siteless != 3 {
		t.Fatalf("window [%v, %v), siteless %d", repo.from, repo.to, metrics.siteless)
	}
	got, ok := publisher.events[0].(shared.PathBacklogObserved)
	if !ok || got.SiteId != "site-1" || got.Window != 30*time.Minute || got.CompletedUnits != 2 || !got.OccurredAt().Equal(backlogNow) {
		t.Fatalf("event = %+v", publisher.events[0])
	}
}

func TestPublishPathBacklog_CancelledPassStopsBeforeTheNextKey(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	repo := &fakeBacklogRepo{backlog: openBacklog()}
	uc := usecases.NewPublishPathBacklog(repo, &backlogPublisherFake{}, backlogClock{}, time.Minute, time.Minute)
	pass, err := uc.Execute(ctx)
	if !errors.Is(err, context.Canceled) || pass.Published != 0 {
		t.Fatalf("pass = %+v, err = %v", pass, err)
	}
}

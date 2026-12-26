package usecases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// PathBacklogKeyTimeout bounds one key's snapshot. A key in flight when
// shutdown begins still finishes, so the drain waits at most this long.
const PathBacklogKeyTimeout = 5 * time.Second

// PathBacklogPass is what one publishing pass did over the keys.
type PathBacklogPass struct {
	// Published snapshots were committed.
	Published int
	// Skipped keys were held by another replica, published too recently, or
	// had nothing left to say.
	Skipped int
	// Failed keys returned an error; the next pass retries them.
	Failed int
}

// PublishPathBacklog raises one PathBacklogObserved per (site, path) with
// open work, and one empty one when such a key drains (ADR-0060). Per key the
// claim, the read, the outbox insert and the version save run in ONE unit of
// work (ADR-0014): replicas never publish one version twice, and a version
// only advances when its event commits.
type PublishPathBacklog struct {
	repo      ports.PathBacklogRepo
	publisher ports.EventPublisher
	clock     ports.Clock
	minGap    time.Duration
	window    time.Duration
	uow       ports.UnitOfWork
	metrics   ports.PathBacklogMetrics
}

// NewPublishPathBacklog builds the use case for a pass every interval, with
// completed units counted over window.
func NewPublishPathBacklog(repo ports.PathBacklogRepo, publisher ports.EventPublisher, clock ports.Clock,
	interval, window time.Duration,
) *PublishPathBacklog {
	// A tenth of slack, so a tick that fires a little early is not skipped.
	return &PublishPathBacklog{repo: repo, publisher: publisher, clock: clock,
		minGap: interval - interval/10, window: window}
}

// WithUnitOfWork runs each key's snapshot in one atomic scope (ADR-0014). The
// runtime always wires it; nil (unit tests) runs directly.
func (uc *PublishPathBacklog) WithUnitOfWork(u ports.UnitOfWork) *PublishPathBacklog {
	uc.uow = u
	return uc
}

// WithMetrics records site-less units and failures; nil records nothing.
func (uc *PublishPathBacklog) WithMetrics(m ports.PathBacklogMetrics) *PublishPathBacklog {
	uc.metrics = m
	return uc
}

// Execute runs one pass. A failing key does not stop the others; their errors
// are joined. A cancelled ctx stops the pass before the next key.
func (uc *PublishPathBacklog) Execute(ctx context.Context) (PathBacklogPass, error) {
	var pass PathBacklogPass
	if err := uc.reportSiteless(ctx); err != nil {
		return pass, err
	}
	keys, err := uc.repo.Keys(ctx)
	if err != nil {
		return pass, fmt.Errorf("list backlog keys: %w", err)
	}
	var errs []error
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return pass, errors.Join(append(errs, err)...)
		}
		published, err := uc.publishKey(ctx, key)
		switch {
		case err != nil:
			pass.Failed++
			errs = append(errs, fmt.Errorf("publish backlog of path %q: %w", sanitizeLog(key.PathId.String()), err))
			uc.failed(ctx)
		case published:
			pass.Published++
		default:
			pass.Skipped++
		}
	}
	return pass, errors.Join(errs...)
}

func (uc *PublishPathBacklog) reportSiteless(ctx context.Context) error {
	if uc.metrics == nil {
		return nil
	}
	units, err := uc.repo.SitelessOpenUnits(ctx)
	if err != nil {
		return fmt.Errorf("count site-less open units: %w", err)
	}
	uc.metrics.SitelessUnits(ctx, units)
	return nil
}

func (uc *PublishPathBacklog) failed(ctx context.Context) {
	if uc.metrics != nil {
		uc.metrics.PublishFailed(ctx)
	}
}

// publishKey publishes one key in its own unit of work, detached from the
// pass's cancellation so a shutdown lets it finish.
func (uc *PublishPathBacklog) publishKey(parent context.Context, key shared.PathBacklogKey) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), PathBacklogKeyTimeout)
	defer cancel()
	published := false
	err := atomically(ctx, uc.uow, func(ctx context.Context) error {
		var err error
		published, err = uc.publishClaimed(ctx, key)
		return err
	})
	if err != nil {
		return false, err
	}
	return published, nil
}

// publishClaimed runs inside the key's unit of work.
func (uc *PublishPathBacklog) publishClaimed(ctx context.Context, key shared.PathBacklogKey) (bool, error) {
	last, claimed, err := uc.repo.Claim(ctx, key)
	if err != nil || !claimed {
		return false, err
	}
	now := uc.clock.Now()
	if !last.ObservedAt.IsZero() && now.Sub(last.ObservedAt) < uc.minGap {
		return false, nil
	}
	backlog, err := uc.repo.Backlog(ctx, key, now.Add(-uc.window), now)
	if err != nil {
		return false, err
	}
	open := len(backlog.Buckets) > 0
	if !open && !last.Open {
		return false, nil
	}
	next := shared.PathBacklogPublication{Version: last.Version + 1, ObservedAt: now, Open: open}
	event := shared.NewPathBacklogObserved(shared.PathBacklogObserved{
		SiteId: key.SiteId, PathId: key.PathId, Version: next.Version, Window: uc.window,
		CompletedUnits: backlog.CompletedUnits, Buckets: backlog.Buckets,
	}, now)
	if err := uc.publisher.Publish(ctx, event); err != nil {
		return false, err
	}
	if err := uc.repo.Save(ctx, key, next); err != nil {
		return false, err
	}
	return true, nil
}

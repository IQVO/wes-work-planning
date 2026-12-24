package usecases

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// FlowSamplePathTimeout bounds one path's sample. A path in flight when
// shutdown begins still finishes (its context is detached from the pass's),
// so the drain waits at most this long.
const FlowSamplePathTimeout = 5 * time.Second

// FlowSamplePass is what one sampling pass did over the active paths.
type FlowSamplePass struct {
	// Sampled paths were observed and their latches saved.
	Sampled int
	// Skipped paths were held by another replica, sampled too recently, or
	// belong to a path family the catalogue no longer recognises.
	Skipped int
	// Failed paths returned an error; they are retried on the next tick.
	Failed int
	// Raised counts the alarm events committed.
	Raised int
}

// SampleFlowSignals is the owner-side sampler (ADR-0057): wes-work-planning
// observes every active path's pool and raises BacklogThresholdBreached,
// PathThrottled and LaborReassignmentFlagged ITSELF, with no external caller.
//
// It reads the same pure projection as SampleBacklog / RebalanceDecision and
// their peek queries (backlogSnapshotOf, rebalanceActionOf, ADR-0055), but
// raises through flowsignal latches: once per rising edge (and again only
// after the reassert window), not once per tick. Per path, the latch claim,
// the pool read, the outbox insert and the latch save run in ONE unit of work
// (ADR-0014): a replica that cannot claim the path's latch row skips it, and
// a latch only moves when its events commit, so replicas never double-emit
// and a failed publish is retried rather than lost.
type SampleFlowSignals struct {
	paths     ports.WorkPoolPaths
	catalogue ports.PathCatalogue
	pools     ports.WorkPoolRepo
	latches   ports.FlowSignalLatchRepo
	publisher ports.EventPublisher
	clock     ports.Clock
	policy    flowsignal.Policy
	uow       ports.UnitOfWork
	metrics   ports.FlowSamplerMetrics
}

// NewSampleFlowSignals samples every path in paths (the paths that have a
// pool) whose family catalogue recognises.
func NewSampleFlowSignals(paths ports.WorkPoolPaths, catalogue ports.PathCatalogue, pools ports.WorkPoolRepo,
	latches ports.FlowSignalLatchRepo, publisher ports.EventPublisher, clock ports.Clock, policy flowsignal.Policy,
) *SampleFlowSignals {
	return &SampleFlowSignals{paths: paths, catalogue: catalogue, pools: pools, latches: latches,
		publisher: publisher, clock: clock, policy: policy}
}

// WithUnitOfWork runs each path's sample in one atomic scope (ADR-0014). The
// runtime always wires it; nil (unit tests) runs directly.
func (uc *SampleFlowSignals) WithUnitOfWork(u ports.UnitOfWork) *SampleFlowSignals {
	uc.uow = u
	return uc
}

// WithMetrics records raised signals and failed paths; nil records nothing.
func (uc *SampleFlowSignals) WithMetrics(m ports.FlowSamplerMetrics) *SampleFlowSignals {
	uc.metrics = m
	return uc
}

// Execute runs one pass over the pooled paths, in id order. A path whose
// family the catalogue no longer recognises (deactivated) is skipped. A
// failing path does not stop the others; their errors are joined. A
// cancelled ctx stops the pass before the next path (graceful shutdown).
func (uc *SampleFlowSignals) Execute(ctx context.Context) (FlowSamplePass, error) {
	ids, err := uc.paths.PathIds(ctx)
	if err != nil {
		return FlowSamplePass{}, fmt.Errorf("list pooled paths: %w", err)
	}
	ids = slices.Clone(ids)
	slices.SortFunc(ids, func(a, b shared.PathId) int { return strings.Compare(a.String(), b.String()) })
	var pass FlowSamplePass
	var errs []error
	for _, pathId := range ids {
		if err := ctx.Err(); err != nil {
			return pass, errors.Join(append(errs, err)...)
		}
		if _, err := uc.catalogue.Lookup(pathId.String()); err != nil {
			pass.Skipped++
			continue
		}
		events, sampled, err := uc.samplePath(ctx, pathId)
		if err != nil {
			pass.Failed++
			errs = append(errs, fmt.Errorf("sample path %q: %w", sanitizeLog(pathId.String()), err))
			uc.pathFailed(ctx, pathId.String())
			continue
		}
		if !sampled {
			pass.Skipped++
			continue
		}
		pass.Sampled++
		pass.Raised += len(events)
		uc.signalsRaised(ctx, events)
	}
	return pass, errors.Join(errs...)
}

// samplePath samples one path in its own unit of work, detached from the
// pass's cancellation so a shutdown lets it finish (bounded by
// FlowSamplePathTimeout). It returns the committed events and whether the
// path was sampled at all.
func (uc *SampleFlowSignals) samplePath(parent context.Context, pathId shared.PathId) ([]shared.DomainEvent, bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), FlowSamplePathTimeout)
	defer cancel()
	var events []shared.DomainEvent
	sampled := false
	err := atomically(ctx, uc.uow, func(ctx context.Context) error {
		latches, claimed, err := uc.latches.ClaimForSampling(ctx, pathId)
		if err != nil || !claimed {
			return err
		}
		now := uc.clock.Now()
		if !latches.Due(now, uc.policy) {
			return nil
		}
		pool, err := uc.pools.FindByPathId(ctx, pathId)
		if errors.Is(err, ports.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		raised := latches.Observe(flowObservationOf(pool), now, uc.policy)
		if len(raised) > 0 {
			if err := uc.publisher.Publish(ctx, raised...); err != nil {
				return err
			}
		}
		if err := uc.latches.Save(ctx, latches); err != nil {
			return err
		}
		events, sampled = raised, true
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	return events, sampled, nil
}

// flowObservationOf is the sample of a pool: the same rules SampleBacklog
// and RebalanceDecision (and their peek queries) apply.
func flowObservationOf(pool *release.WorkPool) flowsignal.Observation {
	action := rebalanceActionOf(pool)
	return flowsignal.Observation{
		BacklogBreached:  backlogSnapshotOf(pool.PathId(), pool).OverAlarmThreshold,
		ThrottleUpstream: action == ThrottleUpstream,
		ReassignLabor:    action == ReassignLabor,
	}
}

func (uc *SampleFlowSignals) signalsRaised(ctx context.Context, events []shared.DomainEvent) {
	if uc.metrics == nil {
		return
	}
	for _, e := range events {
		uc.metrics.SignalRaised(ctx, flowEventPath(e), e.EventName())
	}
}

func (uc *SampleFlowSignals) pathFailed(ctx context.Context, raw string) {
	if uc.metrics != nil {
		uc.metrics.PathFailed(ctx, raw)
	}
}

// flowEventPath is the path of one of the three flow alarm events.
func flowEventPath(e shared.DomainEvent) shared.PathId {
	if b, ok := e.(shared.BacklogThresholdBreached); ok {
		return b.PathId
	}
	if p, ok := e.(shared.PathThrottled); ok {
		return p.PathId
	}
	l, _ := e.(shared.LaborReassignmentFlagged)
	return l.PathId
}

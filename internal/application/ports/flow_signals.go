package ports

import (
	"context"

	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// WorkPoolPaths lists the path ids that have a work pool. The owner-side
// sampler (ADR-0057) samples each of them whose path family the catalogue
// still recognises (ports.PathCatalogue.Lookup): pools are keyed by path
// INSTANCE ids such as "pick-zone-a", the catalogue by family.
type WorkPoolPaths interface {
	PathIds(ctx context.Context) ([]shared.PathId, error)
}

// FlowSignalLatchRepo persists the owner-side sampler's per-path latches
// (ADR-0057).
type FlowSignalLatchRepo interface {
	// ClaimForSampling returns pathId's latches (a never-sampled path gets
	// fresh ones) and LOCKS them for the enclosing UnitOfWork. claimed is
	// false when another replica holds the lock right now: the caller skips
	// the path, the holder samples it. Outside a UnitOfWork the lock lasts
	// only for the call, so callers always run inside one.
	ClaimForSampling(ctx context.Context, pathId shared.PathId) (latches *flowsignal.PathLatches, claimed bool, err error)
	// Save stores the latches in the enclosing UnitOfWork, so the latch
	// change and the events it raised commit together.
	Save(ctx context.Context, latches *flowsignal.PathLatches) error
}

// FlowSamplerMetrics is the outbound telemetry port of the owner-side
// sampler (ADR-0057). A nil FlowSamplerMetrics records nothing.
type FlowSamplerMetrics interface {
	// SignalRaised counts one alarm event committed by the sampler.
	SignalRaised(ctx context.Context, pathId shared.PathId, signal string)
	// PathFailed counts one path whose sample failed (it is retried on the
	// next tick).
	PathFailed(ctx context.Context, pathId string)
}

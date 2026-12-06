package ports

import (
	"context"

	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// ActivePaths lists the canonical ids of the process paths that are active
// in the catalogue right now. Both catalogue adapters (the boot-time file
// and the Kafka-sourced copy) already satisfy it.
type ActivePaths interface {
	Ids() []string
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

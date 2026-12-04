package ports

import (
	"context"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// AutomationCapacity is the read side the release rule needs: the last known
// snapshot of each bound subsystem. A binding with no stored row is simply
// absent from the answer (unknown, fail open).
type AutomationCapacity interface {
	Snapshot(ctx context.Context, bindings []automation.Binding) ([]automation.Capacity, error)
}

// AutomationCapacityRepo is the read model of material-flow-control's
// SubsystemCapacityChanged (ADR-0052), one row per (kind, id).
type AutomationCapacityRepo interface {
	AutomationCapacity
	// Upsert stores c unless a snapshot with a NEWER measured_at is already
	// stored (last write wins by measured_at). It reports whether c was
	// stored; a dropped older snapshot is (false, nil), never an error.
	Upsert(ctx context.Context, c automation.Capacity, eventId string, receivedAt time.Time) (stored bool, err error)
}

// AutomationMetrics is the telemetry port of the automation capacity wave.
// A nil AutomationMetrics records nothing.
type AutomationMetrics interface {
	// CapacityObserved counts a snapshot stored by the consumer.
	CapacityObserved(ctx context.Context, b automation.Binding)
	// ReleaseHeld counts a release refused in enforce mode.
	ReleaseHeld(ctx context.Context, b automation.Binding, reason automation.Reason)
	// ReleaseWouldHold counts a release observe mode let through that enforce
	// would have refused.
	ReleaseWouldHold(ctx context.Context, b automation.Binding, reason automation.Reason)
}

// PickSourceMetrics is the telemetry port of PICK_SOURCE_MODE=allocation
// (ADR-0053). A nil PickSourceMetrics records nothing.
type PickSourceMetrics interface {
	// AllocationSplit counts a line over several allocations (kept
	// plan-less: the split is phase 2 of ADR-0048).
	AllocationSplit(ctx context.Context)
	// AllocationMissing counts a line with no allocation in allocation mode.
	AllocationMissing(ctx context.Context)
}

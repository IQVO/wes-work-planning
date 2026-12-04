package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
)

// Counters of PICK_SOURCE_MODE=allocation (ADR-0053); the collector's
// prometheus exporter turns the dots into pick_allocation_split_total and
// pick_allocation_missing_total.
const (
	pickAllocationSplitCounterName   = "pick.allocation.split"
	pickAllocationMissingCounterName = "pick.allocation.missing"
)

// PickSourceMetrics implements ports.PickSourceMetrics with OTel counters.
type PickSourceMetrics struct {
	split   metric.Int64Counter
	missing metric.Int64Counter
}

var _ ports.PickSourceMetrics = (*PickSourceMetrics)(nil)

func NewPickSourceMetrics() *PickSourceMetrics {
	return &PickSourceMetrics{
		split: newInt64Counter(pickAllocationSplitCounterName,
			metric.WithDescription("Order lines allocated over several totes or bins, kept plan-less (ADR-0053)."),
			metric.WithUnit("{line}")),
		missing: newInt64Counter(pickAllocationMissingCounterName,
			metric.WithDescription("Order lines with no allocation in PICK_SOURCE_MODE=allocation (ADR-0053)."),
			metric.WithUnit("{line}")),
	}
}

func (m *PickSourceMetrics) AllocationSplit(ctx context.Context)   { m.split.Add(ctx, 1) }
func (m *PickSourceMetrics) AllocationMissing(ctx context.Context) { m.missing.Add(ctx, 1) }

package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// Owner-side flow sampler counters (ADR-0057).
const (
	flowSignalsRaisedName = "wes.flow_sampler.signals_raised"
	flowPathsFailedName   = "wes.flow_sampler.path_failures"
	// AttrSignal is the raised event's name.
	AttrSignal = "signal"
)

// FlowSamplerMetrics implements ports.FlowSamplerMetrics with OTel counters
// on the global MeterProvider.
type FlowSamplerMetrics struct {
	raised metric.Int64Counter
	failed metric.Int64Counter
}

var _ ports.FlowSamplerMetrics = (*FlowSamplerMetrics)(nil)

// NewFlowSamplerMetrics builds both counters; an instrument that cannot be
// created falls back to a no-op (instrumentation never fails the sampler).
func NewFlowSamplerMetrics() *FlowSamplerMetrics {
	return &FlowSamplerMetrics{
		raised: newInt64Counter(flowSignalsRaisedName,
			metric.WithDescription("Flow alarm events (BacklogThresholdBreached, PathThrottled, LaborReassignmentFlagged) committed by the owner-side sampler."),
			metric.WithUnit("{event}")),
		failed: newInt64Counter(flowPathsFailedName,
			metric.WithDescription("Paths whose owner-side flow sample failed; each is retried on the next tick."),
			metric.WithUnit("{path}")),
	}
}

// SignalRaised implements ports.FlowSamplerMetrics.
func (m *FlowSamplerMetrics) SignalRaised(ctx context.Context, pathId shared.PathId, signal string) {
	m.raised.Add(ctx, 1, metric.WithAttributes(
		attribute.String(AttrPathId, pathId.String()),
		attribute.String(AttrSignal, signal)))
}

// PathFailed implements ports.FlowSamplerMetrics. The path id is not an
// attribute: a failing id may be malformed, and the label set stays bounded.
func (m *FlowSamplerMetrics) PathFailed(ctx context.Context, _ string) {
	m.failed.Add(ctx, 1)
}

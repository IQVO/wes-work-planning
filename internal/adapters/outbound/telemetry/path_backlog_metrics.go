package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
)

// Backlog snapshot publisher instruments (ADR-0060).
const (
	pathBacklogSitelessName = "wes.path_backlog.siteless_units"
	pathBacklogFailedName   = "wes.path_backlog.publish_failures"
)

// PathBacklogMetrics implements ports.PathBacklogMetrics on the global
// MeterProvider.
type PathBacklogMetrics struct {
	siteless metric.Int64Gauge
	failed   metric.Int64Counter
}

var _ ports.PathBacklogMetrics = (*PathBacklogMetrics)(nil)

// NewPathBacklogMetrics builds both instruments; one that cannot be created
// falls back to a no-op.
func NewPathBacklogMetrics() *PathBacklogMetrics {
	siteless, err := otel.Meter(meterName).Int64Gauge(pathBacklogSitelessName,
		metric.WithDescription("Open work units with no site, left out of the backlog snapshots."),
		metric.WithUnit("{unit}"))
	if err != nil {
		siteless = noop.Int64Gauge{}
	}
	return &PathBacklogMetrics{
		siteless: siteless,
		failed: newInt64Counter(pathBacklogFailedName,
			metric.WithDescription("Backlog snapshots that failed; each is retried on the next pass."),
			metric.WithUnit("{path}")),
	}
}

// SitelessUnits implements ports.PathBacklogMetrics.
func (m *PathBacklogMetrics) SitelessUnits(ctx context.Context, units int) {
	m.siteless.Record(ctx, int64(units))
}

// PublishFailed implements ports.PathBacklogMetrics.
func (m *PathBacklogMetrics) PublishFailed(ctx context.Context) {
	m.failed.Add(ctx, 1)
}

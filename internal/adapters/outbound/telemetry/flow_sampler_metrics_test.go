package telemetry_test

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// ADR-0057: the owner-side sampler counts each raised alarm per path and
// signal, and each failed path without a path label.
func TestFlowSamplerMetrics_CountsRaisedSignalsAndFailures(t *testing.T) {
	reader := useManualReader(t)
	m := telemetry.NewFlowSamplerMetrics()
	ctx := context.Background()
	pathA, _ := shared.NewPathId("pack-a")
	m.SignalRaised(ctx, pathA, "PathThrottled")
	m.SignalRaised(ctx, pathA, "PathThrottled")
	m.SignalRaised(ctx, pathA, "BacklogThresholdBreached")
	m.PathFailed(ctx, "bad\nid")

	var collected metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &collected); err != nil {
		t.Fatal(err)
	}
	if got, found := counterFor(t, collected, "wes.flow_sampler.signals_raised", "signal", "PathThrottled"); !found || got != 2 {
		t.Fatalf("signals_raised{signal=PathThrottled} = %d (found=%v), want 2", got, found)
	}
	if got, found := counterFor(t, collected, "wes.flow_sampler.signals_raised", "path.id", "pack-a"); !found || got < 1 {
		t.Fatalf("signals_raised carries no path.id=pack-a (found=%v)", found)
	}
	var failures int64
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != "wes.flow_sampler.path_failures" {
				continue
			}
			for _, dp := range metric.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Attributes.Len() != 0 {
					t.Fatalf("path_failures must carry no attributes, got %v", dp.Attributes.ToSlice())
				}
				failures += dp.Value
			}
		}
	}
	if failures != 1 {
		t.Fatalf("path_failures = %d, want 1", failures)
	}
}

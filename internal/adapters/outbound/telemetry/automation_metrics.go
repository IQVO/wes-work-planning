package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// Counters of the automation capacity wave (ADR-0052). The OTel Collector's
// prometheus exporter turns the dots into the underscored names the ADR
// lists (automation_capacity_observed_total, release_automation_held_total,
// release_automation_would_hold_total).
const (
	automationObservedCounterName  = "automation_capacity.observed"
	automationHeldCounterName      = "release.automation.held"
	automationWouldHoldCounterName = "release.automation.would_hold"
)

// Attribute keys: dot-separated per ADR-0013.
const (
	attrSubsystemKind = "subsystem.kind"
	attrSubsystemID   = "subsystem.id"
	attrHoldReason    = "hold.reason"
)

// AutomationMetrics implements ports.AutomationMetrics with OTel counters.
type AutomationMetrics struct {
	observed  metric.Int64Counter
	held      metric.Int64Counter
	wouldHold metric.Int64Counter
}

var _ ports.AutomationMetrics = (*AutomationMetrics)(nil)

func NewAutomationMetrics() *AutomationMetrics {
	return &AutomationMetrics{
		observed: newInt64Counter(automationObservedCounterName,
			metric.WithDescription("SubsystemCapacityChanged snapshots stored by the automation capacity consumer."),
			metric.WithUnit("{snapshot}")),
		held: newInt64Counter(automationHeldCounterName,
			metric.WithDescription("Releases refused because the pool's bound automation subsystem is held."),
			metric.WithUnit("{release}")),
		wouldHold: newInt64Counter(automationWouldHoldCounterName,
			metric.WithDescription("Releases observe mode let through that enforce mode would have refused."),
			metric.WithUnit("{release}")),
	}
}

func subsystemAttrs(b automation.Binding) []attribute.KeyValue {
	return []attribute.KeyValue{attribute.String(attrSubsystemKind, string(b.Kind)), attribute.String(attrSubsystemID, b.ID)}
}

func (m *AutomationMetrics) CapacityObserved(ctx context.Context, b automation.Binding) {
	m.observed.Add(ctx, 1, metric.WithAttributes(subsystemAttrs(b)...))
}

func (m *AutomationMetrics) ReleaseHeld(ctx context.Context, b automation.Binding, reason automation.Reason) {
	m.held.Add(ctx, 1, metric.WithAttributes(append(subsystemAttrs(b), attribute.String(attrHoldReason, string(reason)))...))
}

func (m *AutomationMetrics) ReleaseWouldHold(ctx context.Context, b automation.Binding, reason automation.Reason) {
	m.wouldHold.Add(ctx, 1, metric.WithAttributes(append(subsystemAttrs(b), attribute.String(attrHoldReason, string(reason)))...))
}

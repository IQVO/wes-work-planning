package usecases

import (
	"context"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
)

// automationGate is the ADR-0052 release rule's wiring: where the last
// capacity snapshot is read from, the mode and the saturation multiple.
type automationGate struct {
	source  ports.AutomationCapacity
	mode    automation.Mode
	cfg     automation.Config
	metrics ports.AutomationMetrics
}

// WithAutomation arms the release rule of ADR-0052. mode off (or never
// calling this) keeps release byte-identical to today and never reads
// source. observe counts what enforce would refuse and releases anyway;
// enforce refuses with release.ErrAutomationHeld. metrics is optional.
func (uc *ReleaseNextWork) WithAutomation(source ports.AutomationCapacity, mode automation.Mode, cfg automation.Config, metrics ports.AutomationMetrics) *ReleaseNextWork {
	if source == nil || (mode != automation.ModeObserve && mode != automation.ModeEnforce) {
		uc.automation = nil
		return uc
	}
	uc.automation = &automationGate{source: source, mode: mode, cfg: cfg, metrics: metrics}
	return uc
}

// checkAutomation runs BEFORE ReleaseNext, after the empty-pool answer: a
// pool with nothing pending still says ErrEmptyPool. A pool with no bindings
// is never held, a binding with no stored snapshot is unknown and releases
// (fail open, ADR-0013); a failing store read is an error, not "unknown".
func (uc *ReleaseNextWork) checkAutomation(ctx context.Context, pool *release.WorkPool) error {
	g := uc.automation
	if g == nil || pool.BacklogDepth() == 0 {
		return nil
	}
	bindings := pool.AutomationBindings()
	if len(bindings) == 0 {
		return nil
	}
	caps, err := g.source.Snapshot(ctx, bindings)
	if err != nil {
		return err
	}
	d := automation.Verdict(caps, g.cfg)
	if !d.Held {
		return nil
	}
	if g.mode == automation.ModeObserve {
		if g.metrics != nil {
			g.metrics.ReleaseWouldHold(ctx, d.Binding, d.Reason)
		}
		return nil
	}
	if g.metrics != nil {
		g.metrics.ReleaseHeld(ctx, d.Binding, d.Reason)
	}
	return &release.AutomationHeldError{Binding: d.Binding, Reason: d.Reason}
}

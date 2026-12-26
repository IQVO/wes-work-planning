// Package schedule holds the inbound adapters that drive use cases from a
// clock instead of a request or a message.
//
// FlowSampler is the owner-side flow sampler's driver (ADR-0057): every
// interval it runs one SampleFlowSignals pass over the active paths, so
// wes-work-planning raises BacklogThresholdBreached, PathThrottled and
// LaborReassignmentFlagged itself, with no external caller. Every replica of
// cmd/wes runs one; the use case's per-path row claim (SKIP LOCKED) and
// latches keep replicas from double-emitting.
package schedule

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"

	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// Sampler is one sampling pass (usecases.SampleFlowSignals).
type Sampler interface {
	Execute(ctx context.Context) (usecases.FlowSamplePass, error)
}

// FlowSampler runs a Sampler at start and then once per interval.
type FlowSampler struct {
	sampler  Sampler
	interval time.Duration
	logger   *slog.Logger
}

// NewFlowSampler builds the driver. interval must be positive: a disabled
// sampler (interval 0) is simply not built by the composition root.
func NewFlowSampler(sampler Sampler, interval time.Duration, logger *slog.Logger) *FlowSampler {
	if interval <= 0 {
		panic(fmt.Sprintf("schedule: flow sampler interval must be positive, got %v", interval))
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &FlowSampler{sampler: sampler, interval: interval, logger: logger}
}

// Interval is the time between pass starts.
func (s *FlowSampler) Interval() time.Duration { return s.interval }

// Run samples until ctx is cancelled and returns nil then. Cancellation does
// not interrupt the pass in flight: the pass stops before its next path and
// finishes the current one, and Run returns after it, so the drain never
// strands a half-done unit of work.
func (s *FlowSampler) Run(ctx context.Context) error {
	return every(ctx, s.interval, s.runPass)
}

// every runs pass at once and then once per interval until ctx is cancelled;
// it never starts a pass on a cancelled ctx.
func every(ctx context.Context, interval time.Duration, pass func(context.Context)) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if ctx.Err() == nil {
			pass(ctx)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *FlowSampler) runPass(ctx context.Context) {
	pass, err := s.sampler.Execute(ctx)
	attrs := []any{"sampled", pass.Sampled, "skipped", pass.Skipped, "failed", pass.Failed, "raised", pass.Raised}
	if err != nil && ctx.Err() == nil {
		s.logger.Warn("flow sample pass had failures", append(attrs, "error", sanitizeLog(errdesc.Safe(err)))...)
		return
	}
	if pass.Raised > 0 {
		s.logger.Info("flow sample pass raised signals", attrs...)
		return
	}
	s.logger.Debug("flow sample pass", attrs...)
}

// sanitizeLog strips CR and LF so an error carrying a path id or a driver
// message cannot forge a log line.
func sanitizeLog(v string) string {
	return strings.ReplaceAll(strings.ReplaceAll(v, "\r", ""), "\n", "")
}

package main

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/inbound/schedule"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/system"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
)

// The owner-side flow sampler (ADR-0057) runs in cmd/wes, the process that
// owns the pools and the outbox relay. Both knobs are optional; "0" is
// meaningful, malformed or negative falls back to the default:
//
//	FLOW_SAMPLER_INTERVAL           time between passes (default 30s; 0 = sampler off)
//	FLOW_SAMPLER_REASSERT_INTERVAL  raise a still-active signal again after this long
//	                                (default 15m; 0 = rising edge only)
const (
	flowSamplerIntervalEnv     = "FLOW_SAMPLER_INTERVAL"
	flowSamplerReassertEnv     = "FLOW_SAMPLER_REASSERT_INTERVAL"
	defaultFlowSamplerInterval = 30 * time.Second
	defaultFlowSamplerReassert = 15 * time.Minute
)

type flowSamplerConfig struct {
	interval time.Duration
	reassert time.Duration
}

func loadFlowSamplerConfig() flowSamplerConfig {
	return flowSamplerConfig{
		interval: retentionEnv(flowSamplerIntervalEnv, defaultFlowSamplerInterval),
		reassert: retentionEnv(flowSamplerReassertEnv, defaultFlowSamplerReassert),
	}
}

// buildFlowSampler wires SampleFlowSignals over the Postgres repositories,
// the outbox publisher and the catalogue (which filters out deactivated path
// families), or returns nil when FLOW_SAMPLER_INTERVAL is 0. The pool
// repository must list its paths (the Postgres one does); anything else is a
// boot error.
func buildFlowSampler(cfg flowSamplerConfig, repos repositories, publisher ports.EventPublisher, catalogue ports.PathCatalogue, logger *slog.Logger) (*schedule.FlowSampler, error) {
	if cfg.interval == 0 {
		logger.Warn("flow sampler disabled: BacklogThresholdBreached, PathThrottled and LaborReassignmentFlagged are raised only by callers", "env", flowSamplerIntervalEnv)
		return nil, nil
	}
	paths, ok := repos.pools.(ports.WorkPoolPaths)
	if !ok {
		return nil, errors.New("flow sampler: the work pool repository cannot list its paths")
	}
	uc := usecases.NewSampleFlowSignals(paths, catalogue, repos.pools, postgres.NewFlowSignalLatchRepo(repos.pgPool), publisher,
		system.Clock{}, flowsignal.NewPolicy(cfg.interval, cfg.reassert)).
		WithUnitOfWork(repos.uow).
		WithMetrics(telemetry.NewFlowSamplerMetrics())
	logger.Info("flow sampler configured", "interval", cfg.interval.String(), "reassert_interval", cfg.reassert.String())
	return schedule.NewFlowSampler(uc, cfg.interval, logger), nil
}

// startFlowSampler runs the flow sampler (if wired) in the background and
// returns its stop: cancel, then wait for Run to return (the in-flight path
// finishes) or ctx to expire. Stop is idempotent; gracefulShutdown calls it
// before the relay's final pass, run's defer again after.
func (s *serving) startFlowSampler() (stop func(ctx context.Context)) {
	if s.flowSampler == nil {
		return func(context.Context) {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.flowSampler.Run(ctx)
	}()
	var once sync.Once
	return func(waitCtx context.Context) {
		once.Do(cancel)
		waitDone(waitCtx, s.logger, "flow sampler", done)
	}
}

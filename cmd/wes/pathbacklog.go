package main

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/inbound/schedule"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/system"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// The backlog snapshot publisher (ADR-0060) is opt-in:
//
//	PATH_BACKLOG_INTERVAL  time between passes (default 0 = off)
//	PATH_BACKLOG_WINDOW    window completed_units is counted over (default 30m)
const (
	pathBacklogIntervalEnv   = "PATH_BACKLOG_INTERVAL"
	pathBacklogWindowEnv     = "PATH_BACKLOG_WINDOW"
	defaultPathBacklogWindow = 30 * time.Minute
)

type pathBacklogConfig struct {
	interval time.Duration
	window   time.Duration
}

func loadPathBacklogConfig() pathBacklogConfig {
	return pathBacklogConfig{
		interval: retentionEnv(pathBacklogIntervalEnv, 0),
		window:   durationEnv(pathBacklogWindowEnv, defaultPathBacklogWindow),
	}
}

// buildBacklogPublisher wires PublishPathBacklog over Postgres and the outbox
// publisher, or returns nil when PATH_BACKLOG_INTERVAL is 0.
func buildBacklogPublisher(cfg pathBacklogConfig, repos repositories, publisher ports.EventPublisher, logger *slog.Logger) *schedule.BacklogPublisher {
	if cfg.interval == 0 {
		return nil
	}
	uc := usecases.NewPublishPathBacklog(postgres.NewPathBacklogRepo(repos.pgPool), publisher, system.Clock{}, cfg.interval, cfg.window).
		WithUnitOfWork(repos.uow).
		WithMetrics(telemetry.NewPathBacklogMetrics())
	logger.Info("path backlog publisher configured", "interval", cfg.interval.String(), "window", cfg.window.String())
	return schedule.NewBacklogPublisher(uc, cfg.interval, logger)
}

// startSchedules starts the flow sampler (ADR-0057) and the backlog publisher
// (ADR-0060), each only if wired, and returns one stop for both. Stop is
// idempotent.
func (s *serving) startSchedules() (stop func(ctx context.Context)) {
	stopSampler := s.startFlowSampler()
	stopBacklog := s.startBacklogPublisher()
	return func(ctx context.Context) {
		stopSampler(ctx)
		stopBacklog(ctx)
	}
}

func (s *serving) startBacklogPublisher() (stop func(ctx context.Context)) {
	if s.backlogPublisher == nil {
		return func(context.Context) {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = s.backlogPublisher.Run(ctx)
	}()
	var once sync.Once
	return func(waitCtx context.Context) {
		once.Do(cancel)
		waitDone(waitCtx, s.logger, "path backlog publisher", done)
	}
}

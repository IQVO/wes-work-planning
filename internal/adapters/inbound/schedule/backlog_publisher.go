package schedule

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// BacklogSnapshotter is one publishing pass (usecases.PublishPathBacklog).
type BacklogSnapshotter interface {
	Execute(ctx context.Context) (usecases.PathBacklogPass, error)
}

// BacklogPublisher runs a BacklogSnapshotter at start and then once per
// interval (ADR-0060).
type BacklogPublisher struct {
	snapshotter BacklogSnapshotter
	interval    time.Duration
	logger      *slog.Logger
}

// NewBacklogPublisher builds the driver. interval must be positive: a disabled
// publisher (interval 0) is simply not built by the composition root.
func NewBacklogPublisher(snapshotter BacklogSnapshotter, interval time.Duration, logger *slog.Logger) *BacklogPublisher {
	if interval <= 0 {
		panic(fmt.Sprintf("schedule: backlog publisher interval must be positive, got %v", interval))
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &BacklogPublisher{snapshotter: snapshotter, interval: interval, logger: logger}
}

// Run publishes until ctx is cancelled and returns nil then, after the key in
// flight has finished.
func (p *BacklogPublisher) Run(ctx context.Context) error {
	return every(ctx, p.interval, p.runPass)
}

func (p *BacklogPublisher) runPass(ctx context.Context) {
	pass, err := p.snapshotter.Execute(ctx)
	attrs := []any{"published", pass.Published, "skipped", pass.Skipped, "failed", pass.Failed}
	if err != nil && ctx.Err() == nil {
		p.logger.Warn("path backlog pass had failures", append(attrs, "error", sanitizeLog(errdesc.Safe(err)))...)
		return
	}
	p.logger.Debug("path backlog pass", attrs...)
}

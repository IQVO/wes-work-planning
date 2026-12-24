package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/flowsignal"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// FlowSignalLatchRepo implements ports.FlowSignalLatchRepo over the
// flow_signal_latches table (ADR-0057). It is replica-safe the same way the
// outbox relay is (ADR-0014): a row claim is SELECT ... FOR UPDATE SKIP
// LOCKED inside the caller's UnitOfWork, so the replica holding a path's row
// samples it and every other replica skips it until that transaction ends.
type FlowSignalLatchRepo struct {
	pool *pgxpool.Pool
}

var _ ports.FlowSignalLatchRepo = (*FlowSignalLatchRepo)(nil)

// NewFlowSignalLatchRepo constructs the repository over pool.
func NewFlowSignalLatchRepo(pool *pgxpool.Pool) *FlowSignalLatchRepo {
	return &FlowSignalLatchRepo{pool: pool}
}

// ClaimForSampling implements ports.FlowSignalLatchRepo: it locks the path's
// row without waiting, creating it on first sight.
//
// A row that exists but cannot be locked is held by another replica: skip.
// Only a row that does not exist yet is created, on the pool OUTSIDE the
// caller's transaction (committed at once), then locked. Inserting
// unconditionally would make every claim wait on the holder's uncommitted
// UPDATE of the same key (speculative insertion waits for it) and claim the
// row the moment the holder commits. A replica that loses the first-sight
// race may still wait that way once; it then finds the path sampled too
// recently (sampled_at) and skips it.
func (r *FlowSignalLatchRepo) ClaimForSampling(ctx context.Context, pathId shared.PathId) (*flowsignal.PathLatches, bool, error) {
	latches, claimed, err := r.lock(ctx, pathId)
	if err != nil || claimed {
		return latches, claimed, err
	}
	var exists bool
	if err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM flow_signal_latches WHERE path_id = $1)`, pathId.String()).Scan(&exists); err != nil {
		return nil, false, err
	}
	if exists {
		return nil, false, nil
	}
	if _, err := r.pool.Exec(ctx,
		`INSERT INTO flow_signal_latches (path_id) VALUES ($1) ON CONFLICT (path_id) DO NOTHING`,
		pathId.String()); err != nil {
		return nil, false, err
	}
	return r.lock(ctx, pathId)
}

// lock is the SKIP LOCKED claim: claimed is false when the row is absent or
// held by another transaction.
func (r *FlowSignalLatchRepo) lock(ctx context.Context, pathId shared.PathId) (*flowsignal.PathLatches, bool, error) {
	var sampledAt, backlog, throttled, labor *time.Time
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
		SELECT sampled_at, backlog_breached_at, path_throttled_at, labor_reassignment_at
		FROM flow_signal_latches WHERE path_id = $1
		FOR UPDATE SKIP LOCKED`, pathId.String()).Scan(&sampledAt, &backlog, &throttled, &labor)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return flowsignal.RestorePathLatches(pathId, valueOrZero(sampledAt), map[flowsignal.Kind]flowsignal.Latch{
		flowsignal.BacklogBreached:   latchFrom(backlog),
		flowsignal.UpstreamThrottled: latchFrom(throttled),
		flowsignal.LaborReassignment: latchFrom(labor),
	}), true, nil
}

// Save implements ports.FlowSignalLatchRepo.
func (r *FlowSignalLatchRepo) Save(ctx context.Context, latches *flowsignal.PathLatches) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `
		UPDATE flow_signal_latches
		SET sampled_at = $2, backlog_breached_at = $3, path_throttled_at = $4, labor_reassignment_at = $5
		WHERE path_id = $1`,
		latches.PathId().String(),
		nullableTime(latches.SampledAt()),
		raisedAtOf(latches.Latch(flowsignal.BacklogBreached)),
		raisedAtOf(latches.Latch(flowsignal.UpstreamThrottled)),
		raisedAtOf(latches.Latch(flowsignal.LaborReassignment)))
	return err
}

func valueOrZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}

func latchFrom(raisedAt *time.Time) flowsignal.Latch {
	if raisedAt == nil {
		return flowsignal.Inactive()
	}
	return flowsignal.ActiveSince(*raisedAt)
}

func raisedAtOf(l flowsignal.Latch) *time.Time {
	if !l.Active() {
		return nil
	}
	t := l.RaisedAt()
	return &t
}

func nullableTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

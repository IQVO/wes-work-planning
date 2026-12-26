package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// PathBacklogRepo implements ports.PathBacklogRepo (ADR-0060): the grouped
// backlog over work_units and the per-key version in
// path_backlog_publications. The claim is FOR UPDATE SKIP LOCKED inside the
// caller's UnitOfWork, as for the flow latches (ADR-0057).
type PathBacklogRepo struct {
	pool *pgxpool.Pool
}

var _ ports.PathBacklogRepo = (*PathBacklogRepo)(nil)

// NewPathBacklogRepo constructs the repository over pool.
func NewPathBacklogRepo(pool *pgxpool.Pool) *PathBacklogRepo {
	return &PathBacklogRepo{pool: pool}
}

// Keys implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) Keys(ctx context.Context) ([]shared.PathBacklogKey, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT site_id, path_id FROM work_units
		WHERE state IN ('Pending', 'Released') AND site_id <> ''
		UNION
		SELECT site_id, path_id FROM path_backlog_publications WHERE open
		ORDER BY site_id, path_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys []shared.PathBacklogKey
	for rows.Next() {
		var siteId, rawPath string
		if err := rows.Scan(&siteId, &rawPath); err != nil {
			return nil, err
		}
		pathId, err := shared.NewPathId(rawPath)
		if err != nil {
			return nil, err
		}
		keys = append(keys, shared.PathBacklogKey{SiteId: siteId, PathId: pathId})
	}
	return keys, rows.Err()
}

// SitelessOpenUnits implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) SitelessOpenUnits(ctx context.Context) (int, error) {
	var units int
	err := querierFrom(ctx, r.pool).QueryRow(ctx,
		`SELECT count(*) FROM work_units WHERE state IN ('Pending', 'Released') AND site_id = ''`).Scan(&units)
	return units, err
}

// Claim implements ports.PathBacklogRepo. A missing row is created on the
// pool, outside the caller's transaction, then locked (see
// FlowSignalLatchRepo.ClaimForSampling for why).
func (r *PathBacklogRepo) Claim(ctx context.Context, key shared.PathBacklogKey) (shared.PathBacklogPublication, bool, error) {
	last, claimed, err := r.lock(ctx, key)
	if err != nil || claimed {
		return last, claimed, err
	}
	if _, err := r.pool.Exec(ctx, `
		INSERT INTO path_backlog_publications (site_id, path_id) VALUES ($1, $2)
		ON CONFLICT (site_id, path_id) DO NOTHING`, key.SiteId, key.PathId.String()); err != nil {
		return shared.PathBacklogPublication{}, false, err
	}
	return r.lock(ctx, key)
}

func (r *PathBacklogRepo) lock(ctx context.Context, key shared.PathBacklogKey) (shared.PathBacklogPublication, bool, error) {
	var last shared.PathBacklogPublication
	var observedAt *time.Time
	err := querierFrom(ctx, r.pool).QueryRow(ctx, `
		SELECT version, observed_at, open FROM path_backlog_publications
		WHERE site_id = $1 AND path_id = $2
		FOR UPDATE SKIP LOCKED`, key.SiteId, key.PathId.String()).Scan(&last.Version, &observedAt, &last.Open)
	if errors.Is(err, pgx.ErrNoRows) {
		return shared.PathBacklogPublication{}, false, nil
	}
	if err != nil {
		return shared.PathBacklogPublication{}, false, err
	}
	last.ObservedAt = valueOrZero(observedAt)
	return last, true, nil
}

// Backlog implements ports.PathBacklogRepo. One statement, so the open work
// and the completed count come from the same database snapshot. The row with
// a NULL cpt carries the completed count.
func (r *PathBacklogRepo) Backlog(ctx context.Context, key shared.PathBacklogKey, from, to time.Time) (shared.PathBacklog, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT cpt,
		       count(*) FILTER (WHERE state = 'Pending'),
		       count(*) FILTER (WHERE state = 'Released')
		FROM work_units
		WHERE site_id = $1 AND path_id = $2 AND state IN ('Pending', 'Released')
		GROUP BY cpt
		UNION ALL
		SELECT NULL, count(*), 0
		FROM work_units
		WHERE site_id = $1 AND path_id = $2 AND state = 'Completed'
		  AND completed_at >= $3 AND completed_at < $4
		ORDER BY 1 NULLS FIRST`, key.SiteId, key.PathId.String(), from, to)
	if err != nil {
		return shared.PathBacklog{}, err
	}
	defer rows.Close()
	var backlog shared.PathBacklog
	for rows.Next() {
		var cpt *time.Time
		var first, released int
		if err := rows.Scan(&cpt, &first, &released); err != nil {
			return shared.PathBacklog{}, err
		}
		if cpt == nil {
			backlog.CompletedUnits = first
			continue
		}
		backlog.Buckets = append(backlog.Buckets,
			shared.BacklogBucket{CutoffAt: cpt.UTC(), PendingUnits: first, ReleasedUnits: released})
	}
	return backlog, rows.Err()
}

// Save implements ports.PathBacklogRepo.
func (r *PathBacklogRepo) Save(ctx context.Context, key shared.PathBacklogKey, p shared.PathBacklogPublication) error {
	_, err := querierFrom(ctx, r.pool).Exec(ctx, `
		UPDATE path_backlog_publications SET version = $3, observed_at = $4, open = $5
		WHERE site_id = $1 AND path_id = $2`,
		key.SiteId, key.PathId.String(), p.Version, nullableTime(p.ObservedAt), p.Open)
	return err
}

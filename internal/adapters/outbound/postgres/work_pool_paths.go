package postgres

import (
	"context"
	"fmt"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

var _ ports.WorkPoolPaths = (*WorkPoolRepo)(nil)

// PathIds implements ports.WorkPoolPaths: every path that has a work pool,
// in id order (ADR-0057's sampler walks them).
func (r *WorkPoolRepo) PathIds(ctx context.Context) ([]shared.PathId, error) {
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `SELECT path_id FROM work_pools ORDER BY path_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []shared.PathId
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		id, err := shared.NewPathId(raw)
		if err != nil {
			return nil, fmt.Errorf("work_pools.path_id %q: %w", raw, err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

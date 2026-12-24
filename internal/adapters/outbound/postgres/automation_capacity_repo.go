package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// AutomationCapacityRepo is the Postgres ports.AutomationCapacityRepo over
// the automation_capacity table (migration 0017, ADR-0052).
type AutomationCapacityRepo struct {
	pool *pgxpool.Pool
}

var _ ports.AutomationCapacityRepo = (*AutomationCapacityRepo)(nil)

func NewAutomationCapacityRepo(pool *pgxpool.Pool) *AutomationCapacityRepo {
	return &AutomationCapacityRepo{pool: pool}
}

// Upsert is one statement: the conflict update only fires when the stored
// measured_at is not newer, so an older snapshot affects no row.
func (r *AutomationCapacityRepo) Upsert(ctx context.Context, c automation.Capacity, eventId string, receivedAt time.Time) (bool, error) {
	tag, err := querierFrom(ctx, r.pool).Exec(ctx, `
		INSERT INTO automation_capacity (subsystem_kind, subsystem_id, status, units_total, units_available, open_work,
			capacity_per_hour, buffer_limit, occupied, queue_depth, measured_at, event_id, received_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		ON CONFLICT (subsystem_kind, subsystem_id) DO UPDATE SET
			status = EXCLUDED.status, units_total = EXCLUDED.units_total, units_available = EXCLUDED.units_available,
			open_work = EXCLUDED.open_work, capacity_per_hour = EXCLUDED.capacity_per_hour,
			buffer_limit = EXCLUDED.buffer_limit, occupied = EXCLUDED.occupied, queue_depth = EXCLUDED.queue_depth,
			measured_at = EXCLUDED.measured_at, event_id = EXCLUDED.event_id, received_at = EXCLUDED.received_at
		WHERE automation_capacity.measured_at <= EXCLUDED.measured_at
	`, string(c.Kind), c.ID, string(c.Status), c.UnitsTotal, c.UnitsAvailable, c.OpenWork,
		c.CapacityPerHour, c.BufferLimit, c.Occupied, c.QueueDepth, c.MeasuredAt, eventId, receivedAt)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Snapshot returns the stored rows of the given bindings (absent = unknown).
func (r *AutomationCapacityRepo) Snapshot(ctx context.Context, bindings []automation.Binding) ([]automation.Capacity, error) {
	if len(bindings) == 0 {
		return nil, nil
	}
	kinds := make([]string, len(bindings))
	ids := make([]string, len(bindings))
	for i, b := range bindings {
		kinds[i], ids[i] = string(b.Kind), b.ID
	}
	rows, err := querierFrom(ctx, r.pool).Query(ctx, `
		SELECT c.subsystem_kind, c.subsystem_id, c.status, c.units_total, c.units_available, c.open_work,
			c.capacity_per_hour, c.buffer_limit, c.occupied, c.queue_depth, c.measured_at
		FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS b(kind, id, ord)
		JOIN automation_capacity c ON c.subsystem_kind = b.kind AND c.subsystem_id = b.id
		ORDER BY b.ord
	`, kinds, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []automation.Capacity
	for rows.Next() {
		var c automation.Capacity
		var kind, status string
		if err := rows.Scan(&kind, &c.ID, &status, &c.UnitsTotal, &c.UnitsAvailable, &c.OpenWork,
			&c.CapacityPerHour, &c.BufferLimit, &c.Occupied, &c.QueueDepth, &c.MeasuredAt); err != nil {
			return nil, err
		}
		c.Kind, c.Status = automation.Kind(kind), automation.Status(status)
		out = append(out, c)
	}
	return out, rows.Err()
}

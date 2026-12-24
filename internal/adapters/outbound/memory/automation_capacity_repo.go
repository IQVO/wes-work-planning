package memory

import (
	"context"
	"sync"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// AutomationCapacityRepo is the in-memory twin of the Postgres
// ports.AutomationCapacityRepo; both pass the same contract suite.
type AutomationCapacityRepo struct {
	mu   sync.Mutex
	rows map[string]automation.Capacity
}

var _ ports.AutomationCapacityRepo = (*AutomationCapacityRepo)(nil)

func NewAutomationCapacityRepo() *AutomationCapacityRepo {
	return &AutomationCapacityRepo{rows: map[string]automation.Capacity{}}
}

// Upsert stores c unless a snapshot with a newer measured_at exists.
func (r *AutomationCapacityRepo) Upsert(_ context.Context, c automation.Capacity, _ string, _ time.Time) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := c.Binding().Key()
	if cur, ok := r.rows[key]; ok && cur.MeasuredAt.After(c.MeasuredAt) {
		return false, nil
	}
	r.rows[key] = c
	return true, nil
}

// Snapshot returns the stored rows of the given bindings, in binding order.
func (r *AutomationCapacityRepo) Snapshot(_ context.Context, bindings []automation.Binding) ([]automation.Capacity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []automation.Capacity
	for _, b := range bindings {
		if c, ok := r.rows[b.Key()]; ok {
			out = append(out, c)
		}
	}
	return out, nil
}

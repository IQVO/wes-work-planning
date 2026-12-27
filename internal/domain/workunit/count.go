package workunit

import (
	"fmt"
	"strings"
)

// MaxCountTaskIdLen bounds the count task id, like
// MaxReplenishmentRequestIdLen: it becomes part of the work unit id.
const MaxCountTaskIdLen = 200

// CountWork is the inventory-storage count task a COUNT work unit executes
// (ADR-0063): count Bin for the task TaskId. SKU is empty when the whole bin
// is to be counted. Reason is the producer's trigger, carried as is: a new
// trigger there must not poison this consumer. No expected quantity is known,
// so the count is blind.
type CountWork struct {
	TaskId string
	Bin    string
	SKU    string
	Reason string
}

// NewCountWork validates and builds the work. Every string is trimmed; the
// task id, bin and reason are required.
func NewCountWork(taskId, bin, sku, reason string) (CountWork, error) {
	c := CountWork{
		TaskId: strings.TrimSpace(taskId),
		Bin:    strings.TrimSpace(bin),
		SKU:    strings.TrimSpace(sku),
		Reason: strings.TrimSpace(reason),
	}
	if c.TaskId == "" || len(c.TaskId) > MaxCountTaskIdLen {
		return CountWork{}, fmt.Errorf("%w: count_task_id is required, at most %d characters", ErrInvalidCountWork, MaxCountTaskIdLen)
	}
	if c.Bin == "" {
		return CountWork{}, fmt.Errorf("%w: bin is required", ErrInvalidCountWork)
	}
	if c.Reason == "" {
		return CountWork{}, fmt.Errorf("%w: reason is required", ErrInvalidCountWork)
	}
	return c, nil
}

// CountWorkUnitId is the deterministic id of the work unit planned for a
// count task: "count-<task_id>".
func CountWorkUnitId(taskId string) string {
	return "count-" + strings.TrimSpace(taskId)
}

// Count returns the count task a COUNT unit executes (ADR-0063); ok is false
// for every other unit.
func (w *WorkUnit) Count() (count CountWork, ok bool) {
	if w.count == nil {
		return CountWork{}, false
	}
	return *w.count, true
}

// WithCount records the validated count work (built by NewCountWork) at
// construction. It sets the unit's SKU and COUNT kind from it.
func WithCount(count CountWork) Option {
	return func(w *WorkUnit) error {
		w.count = &count
		w.sku = count.SKU
		w.workKind = WorkKindCount
		return nil
	}
}

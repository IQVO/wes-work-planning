package usecases

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ApplyCountTaskCompletedRequest is one inventory-storage CountTaskCompleted.
type ApplyCountTaskCompletedRequest struct {
	EventId    string
	OccurredAt time.Time
	TaskId     string
}

// ApplyCountTaskCompleted withdraws the COUNT unit of a task that was settled
// before the unit was released (ADR-0063), for example by a manual cycle
// count. Released work is left to run.
type ApplyCountTaskCompleted struct {
	workUnits ports.WorkUnitRepo
	pools     ports.WorkPoolRepo
	processed ports.ProcessedEventRepo
	clock     ports.Clock
	uow       ports.UnitOfWork
}

func NewApplyCountTaskCompleted(workUnits ports.WorkUnitRepo, pools ports.WorkPoolRepo, processed ports.ProcessedEventRepo, clock ports.Clock) *ApplyCountTaskCompleted {
	return &ApplyCountTaskCompleted{workUnits: workUnits, pools: pools, processed: processed, clock: clock}
}

// WithUnitOfWork brackets the processed-event mark and every write in one
// atomic scope (ADR-0014).
func (uc *ApplyCountTaskCompleted) WithUnitOfWork(u ports.UnitOfWork) *ApplyCountTaskCompleted {
	uc.uow = u
	return uc
}

// Execute applies one completion. A blank task id is an error with nothing
// committed.
func (uc *ApplyCountTaskCompleted) Execute(ctx context.Context, req ApplyCountTaskCompletedRequest) (CountOutcome, error) {
	outcome := CountWithdrawn
	already, err := onceAtomically(ctx, uc.uow, uc.processed, req.EventId, req.OccurredAt, func(ctx context.Context) error {
		taskId := strings.TrimSpace(req.TaskId)
		if taskId == "" {
			return workunit.ErrInvalidCountWork
		}
		return retryOnPoolConflict(ctx, func(ctx context.Context) error {
			var err error
			outcome, err = uc.withdrawOnce(ctx, workunit.CountWorkUnitId(taskId))
			return err
		})
	})
	if err != nil {
		return CountWithdrawn, err
	}
	if already {
		return CountAlreadyProcessed, nil
	}
	return outcome, nil
}

// withdrawOnce is one optimistic attempt.
func (uc *ApplyCountTaskCompleted) withdrawOnce(ctx context.Context, unitId string) (CountOutcome, error) {
	unit, err := uc.workUnits.FindById(ctx, unitId)
	if errors.Is(err, ports.ErrNotFound) {
		return CountUnknownTask, nil
	}
	if err != nil {
		return CountWithdrawn, err
	}
	if unit.State() != workunit.Pending {
		return CountNotPending, nil
	}
	if err := unit.Cancel(uc.clock.Now()); err != nil {
		return CountWithdrawn, err
	}
	return CountWithdrawn, atomically(ctx, uc.uow, func(ctx context.Context) error {
		if err := withdrawFromPool(ctx, uc.pools, unit); err != nil {
			return err
		}
		return uc.workUnits.Save(ctx, unit)
	})
}

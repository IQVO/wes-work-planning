package usecases

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// CountPathId is the process path every count task is released on (ADR-0063).
const CountPathId = "COUNT"

// ErrInvalidCountTask marks a CountTaskRaised that cannot be planned because
// a field only this context needs is missing. Deterministic.
var ErrInvalidCountTask = errors.New("invalid count task")

// CountOutcome reports what a count use case did with one event.
type CountOutcome int

const (
	// CountPlanned: a COUNT work unit was pooled.
	CountPlanned CountOutcome = iota
	// CountAlreadyProcessed: a redelivery of the same CloudEvents id.
	CountAlreadyProcessed
	// CountAlreadyPlanned: another event for a task whose unit exists.
	CountAlreadyPlanned
	// CountWithdrawn: a Pending unit was cancelled, the task being settled.
	CountWithdrawn
	// CountUnknownTask: a completion of a task never planned here.
	CountUnknownTask
	// CountNotPending: a completion for a unit already released or ended.
	CountNotPending
)

// String names the outcome for logs.
func (o CountOutcome) String() string {
	switch o {
	case CountPlanned:
		return "planned"
	case CountAlreadyProcessed:
		return "already_processed"
	case CountAlreadyPlanned:
		return "already_planned"
	case CountWithdrawn:
		return "withdrawn"
	case CountUnknownTask:
		return "unknown_task"
	case CountNotPending:
		return "not_pending"
	default:
		return unknownReason
	}
}

// ApplyCountTaskRaisedRequest is one inventory-storage CountTaskRaised.
type ApplyCountTaskRaisedRequest struct {
	EventId    string
	OccurredAt time.Time
	TaskId     string
	SiteCode   string
	Bin        string
	SKU        string
	Reason     string
	DueAt      time.Time
}

// ApplyCountTaskRaised plans ONE COUNT work unit ("count-<task_id>", CPT =
// due_at) per count task, with the processed-event mark and every write in one
// atomic scope (ADR-0028).
type ApplyCountTaskRaised struct {
	workUnits ports.WorkUnitRepo
	pools     ports.WorkPoolRepo
	processed ports.ProcessedEventRepo
	catalogue ports.PathCatalogue
	publisher ports.EventPublisher
	clock     ports.Clock
	uow       ports.UnitOfWork
}

func NewApplyCountTaskRaised(workUnits ports.WorkUnitRepo, pools ports.WorkPoolRepo, processed ports.ProcessedEventRepo, catalogue ports.PathCatalogue, publisher ports.EventPublisher, clock ports.Clock) *ApplyCountTaskRaised {
	return &ApplyCountTaskRaised{workUnits: workUnits, pools: pools, processed: processed, catalogue: catalogue, publisher: publisher, clock: clock}
}

// WithUnitOfWork brackets the processed-event mark and every write in one
// atomic scope (ADR-0014).
func (uc *ApplyCountTaskRaised) WithUnitOfWork(u ports.UnitOfWork) *ApplyCountTaskRaised {
	uc.uow = u
	return uc
}

// Execute plans one count task. A broken event or a catalogue without COUNT is
// returned as an error with nothing committed.
func (uc *ApplyCountTaskRaised) Execute(ctx context.Context, req ApplyCountTaskRaisedRequest) (CountOutcome, error) {
	outcome := CountPlanned
	already, err := onceAtomically(ctx, uc.uow, uc.processed, req.EventId, req.OccurredAt, func(ctx context.Context) error {
		unit, err := uc.unitOf(req)
		if err != nil {
			return err
		}
		return retryOnPoolConflict(ctx, func(ctx context.Context) error {
			var err error
			outcome, err = uc.planOnce(ctx, unit)
			return err
		})
	})
	if err != nil {
		return CountPlanned, err
	}
	if already {
		return CountAlreadyProcessed, nil
	}
	return outcome, nil
}

// unitOf validates the event into a Pending COUNT unit.
func (uc *ApplyCountTaskRaised) unitOf(req ApplyCountTaskRaisedRequest) (*workunit.WorkUnit, error) {
	count, err := workunit.NewCountWork(req.TaskId, req.Bin, req.SKU, req.Reason)
	if err != nil {
		return nil, err
	}
	site := strings.TrimSpace(req.SiteCode)
	if site == "" {
		return nil, fmt.Errorf("%w: site_code is required", ErrInvalidCountTask)
	}
	if req.DueAt.IsZero() {
		return nil, fmt.Errorf("%w: due_at is required", ErrInvalidCountTask)
	}
	if _, err := uc.catalogue.Lookup(CountPathId); err != nil {
		return nil, err
	}
	pathId, err := shared.NewPathId(CountPathId)
	if err != nil {
		return nil, err
	}
	return workunit.NewWorkUnit(workunit.CountWorkUnitId(count.TaskId), pathId, shared.NewCPT(req.DueAt), count.TaskId,
		workunit.WithSiteId(site), workunit.WithCount(count))
}

// planOnce is one optimistic attempt. The pool is saved FIRST so a lost race
// fails before anything else is written.
func (uc *ApplyCountTaskRaised) planOnce(ctx context.Context, unit *workunit.WorkUnit) (CountOutcome, error) {
	_, err := uc.workUnits.FindById(ctx, unit.Id())
	if err == nil {
		return CountAlreadyPlanned, nil
	}
	if !errors.Is(err, ports.ErrNotFound) {
		return CountPlanned, err
	}
	pool, err := loadOrNewPool(ctx, uc.pools, unit.PathId())
	if err != nil {
		return CountPlanned, err
	}
	if err := pool.Enqueue(unit.Id(), unit.CPT()); err != nil {
		if errors.Is(err, release.ErrDuplicateEntry) {
			return CountAlreadyPlanned, nil
		}
		return CountPlanned, err
	}
	event := shared.NewWorkUnitCreated(unit.Id(), unit.PathId(), uc.clock.Now()).WithOrigin(unit.Reference(), unit.LineNo())
	return CountPlanned, atomically(ctx, uc.uow, func(ctx context.Context) error {
		if err := uc.pools.Save(ctx, pool); err != nil {
			return err
		}
		if err := uc.workUnits.Save(ctx, unit); err != nil {
			return err
		}
		return uc.publisher.Publish(ctx, event)
	})
}

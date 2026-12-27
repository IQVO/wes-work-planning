package usecases

import (
	"context"
	"errors"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// PickShortOutcome reports what ApplyPickShortReported did with one
// fulfillment-execution PickShortReported event.
type PickShortOutcome int

const (
	// PickShortApplied: the work unit ended Shorted and its WIP slot is free.
	PickShortApplied PickShortOutcome = iota
	// PickShortAlreadyProcessed: a redelivery; nothing was changed.
	PickShortAlreadyProcessed
	// PickShortUnmatched: the event does not identify exactly one released
	// work unit. It is marked processed and nothing else changes.
	PickShortUnmatched
)

// ApplyPickShortReported frees the WIP slot of the work unit a short pick was
// reported on (ADR-0062). The unit is the one the event names (work_unit_id);
// when it names none, or one this context never planned, it is found by order
// reference and line number.
type ApplyPickShortReported struct {
	workUnits        ports.WorkUnitRepo
	recordCompletion *RecordCompletion
	processed        ports.ProcessedEventRepo
	uow              ports.UnitOfWork
}

func NewApplyPickShortReported(workUnits ports.WorkUnitRepo, recordCompletion *RecordCompletion, processed ports.ProcessedEventRepo) *ApplyPickShortReported {
	return &ApplyPickShortReported{workUnits: workUnits, recordCompletion: recordCompletion, processed: processed}
}

// WithUnitOfWork brackets the processed-event mark and the writes in one
// atomic scope (ADR-0028).
func (uc *ApplyPickShortReported) WithUnitOfWork(u ports.UnitOfWork) *ApplyPickShortReported {
	uc.uow = u
	return uc
}

type ApplyPickShortReportedRequest struct {
	EventId    string
	WorkUnitId string
	OrderRef   string
	LineNo     int
	OccurredAt time.Time
}

// Execute applies one PickShortReported.
func (uc *ApplyPickShortReported) Execute(ctx context.Context, req ApplyPickShortReportedRequest) (PickShortOutcome, error) {
	outcome := PickShortApplied
	alreadyProcessed, err := onceAtomically(ctx, uc.uow, uc.processed, req.EventId, req.OccurredAt, func(ctx context.Context) error {
		id, err := uc.shortedUnit(ctx, req)
		if err != nil {
			return err
		}
		if id == "" {
			outcome = PickShortUnmatched
			return nil
		}
		return uc.recordCompletion.ExecuteShort(ctx, RecordCompletionRequest{WorkUnitId: id})
	})
	if err != nil {
		return PickShortApplied, err
	}
	if alreadyProcessed {
		return PickShortAlreadyProcessed, nil
	}
	return outcome, nil
}

// shortedUnit returns the id of the unit to short, or "" when the event
// identifies none. A known WorkUnitId is authoritative: when that unit cannot
// be shorted, the order line is NOT searched, since that would free the slot
// of a unit the event does not mean.
func (uc *ApplyPickShortReported) shortedUnit(ctx context.Context, req ApplyPickShortReportedRequest) (string, error) {
	if req.WorkUnitId != "" {
		u, err := uc.workUnits.FindById(ctx, req.WorkUnitId)
		switch {
		case err == nil:
			// A transfer pick has no order line, so only its id finds it.
			pick := isPickWork(u.WorkKind()) || u.WorkKind() == workunit.WorkKindTransferPick
			if u.State() != workunit.Released || !pick {
				return "", nil
			}
			return u.Id(), nil
		case !errors.Is(err, ports.ErrNotFound):
			return "", err
		}
	}
	return uc.releasedPickUnit(ctx, req.OrderRef, req.LineNo)
}

// releasedPickUnit returns the id of the single Released pick unit of the
// order line, or "" when there is none or more than one: freeing the wrong
// unit's slot would be worse than leaving this one held.
func (uc *ApplyPickShortReported) releasedPickUnit(ctx context.Context, orderRef string, lineNo int) (string, error) {
	if orderRef == "" || lineNo <= 0 {
		return "", nil
	}
	units, err := uc.workUnits.FindByReference(ctx, orderRef)
	if err != nil {
		return "", err
	}
	id := ""
	for _, u := range units {
		if u.LineNo() != lineNo || u.State() != workunit.Released || !isPickWork(u.WorkKind()) {
			continue
		}
		if id != "" {
			return "", nil
		}
		id = u.Id()
	}
	return id, nil
}

// isPickWork reports whether a unit of this kind can be an order pick: plain
// order work or a pack-aware pick.
func isPickWork(k workunit.WorkKind) bool {
	return k == "" || k == workunit.WorkKindCasePick || k == workunit.WorkKindEachPick
}

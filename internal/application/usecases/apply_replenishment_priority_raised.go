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

// ApplyReplenishmentPriorityRaisedRequest is one ReplenishmentPriorityRaised
// occurrence, as published by pick-face-replenishment.
type ApplyReplenishmentPriorityRaisedRequest struct {
	EventId string
	// OccurredAt is the CloudEvents time: the new CPT counts from it.
	OccurredAt time.Time
	RequestId  string
	Priority   string
}

// ApplyReplenishmentPriorityRaised is the inbound-event use case behind
// pick-face-replenishment's ReplenishmentPriorityRaised (ADR-0061): the
// request's still-Pending REPLENISH unit becomes URGENT and its CPT moves to
// event time + the urgent horizon, unless it is already earlier. No event is
// published.
type ApplyReplenishmentPriorityRaised struct {
	workUnits ports.WorkUnitRepo
	pools     ports.WorkPoolRepo
	processed ports.ProcessedEventRepo
	uow       ports.UnitOfWork
	urgent    time.Duration
}

// NewApplyReplenishmentPriorityRaised builds the use case with the default
// urgent CPT horizon.
func NewApplyReplenishmentPriorityRaised(workUnits ports.WorkUnitRepo, pools ports.WorkPoolRepo, processed ports.ProcessedEventRepo) *ApplyReplenishmentPriorityRaised {
	return &ApplyReplenishmentPriorityRaised{workUnits: workUnits, pools: pools, processed: processed, urgent: DefaultReplenishmentUrgentCPTHorizon}
}

// WithUnitOfWork brackets the processed-event mark and every write in one
// atomic scope (ADR-0014).
func (uc *ApplyReplenishmentPriorityRaised) WithUnitOfWork(u ports.UnitOfWork) *ApplyReplenishmentPriorityRaised {
	uc.uow = u
	return uc
}

// WithUrgentHorizon sets how far after the event the raised CPT lies
// (REPLENISHMENT_URGENT_CPT_HORIZON). A non-positive value keeps the current
// one.
func (uc *ApplyReplenishmentPriorityRaised) WithUrgentHorizon(urgent time.Duration) *ApplyReplenishmentPriorityRaised {
	if urgent > 0 {
		uc.urgent = urgent
	}
	return uc
}

// Execute applies one priority raise. A broken event is returned as an error
// with nothing committed (deterministic poison).
func (uc *ApplyReplenishmentPriorityRaised) Execute(ctx context.Context, req ApplyReplenishmentPriorityRaisedRequest) (ReplenishmentOutcome, error) {
	outcome := ReplenishmentExpedited
	already, err := onceAtomically(ctx, uc.uow, uc.processed, req.EventId, req.OccurredAt, func(ctx context.Context) error {
		requestId, err := raisedRequestId(req)
		if err != nil {
			return err
		}
		return retryOnPoolConflict(ctx, func(ctx context.Context) error {
			var err error
			outcome, err = uc.expediteOnce(ctx, workunit.ReplenishmentWorkUnitId(requestId), shared.NewCPT(req.OccurredAt.Add(uc.urgent)))
			return err
		})
	})
	if err != nil {
		return ReplenishmentExpedited, err
	}
	if already {
		return ReplenishmentAlreadyProcessed, nil
	}
	return outcome, nil
}

// raisedRequestId validates the event and returns its request id. The only
// priority the producer raises to is URGENT.
func raisedRequestId(req ApplyReplenishmentPriorityRaisedRequest) (string, error) {
	requestId := strings.TrimSpace(req.RequestId)
	if requestId == "" {
		return "", workunit.ErrInvalidReplenishmentMove
	}
	if req.Priority != workunit.ReplenishmentPriorityUrgent.String() {
		return "", workunit.ErrUnknownReplenishmentPriority
	}
	if req.OccurredAt.IsZero() {
		return "", fmt.Errorf("%w: event time is required", ErrInvalidReplenishmentRequest)
	}
	return requestId, nil
}

// expediteOnce is one optimistic attempt. The pool is saved FIRST so a lost
// race (a concurrent release) fails before the unit is written; a unit whose
// pool entry is not pending is left alone.
func (uc *ApplyReplenishmentPriorityRaised) expediteOnce(ctx context.Context, unitId string, cpt shared.CPT) (ReplenishmentOutcome, error) {
	unit, err := uc.workUnits.FindById(ctx, unitId)
	if errors.Is(err, ports.ErrNotFound) {
		return ReplenishmentUnknownRequest, nil
	}
	if err != nil {
		return ReplenishmentExpedited, err
	}
	if unit.State() != workunit.Pending {
		return ReplenishmentNotPending, nil
	}
	changed, err := unit.ExpediteReplenishment(cpt)
	if err != nil {
		return ReplenishmentExpedited, err
	}
	if !changed {
		return ReplenishmentAlreadyUrgent, nil
	}
	pool, err := uc.pools.FindByPathId(ctx, unit.PathId())
	if errors.Is(err, ports.ErrNotFound) {
		return ReplenishmentNotPending, nil
	}
	if err != nil {
		return ReplenishmentExpedited, err
	}
	if err := pool.Reprioritize(unit.Id(), unit.CPT()); err != nil {
		if errors.Is(err, release.ErrUnknownEntry) || errors.Is(err, release.ErrAlreadyReleased) {
			return ReplenishmentNotPending, nil
		}
		return ReplenishmentExpedited, err
	}
	return ReplenishmentExpedited, atomically(ctx, uc.uow, func(ctx context.Context) error {
		if err := uc.pools.Save(ctx, pool); err != nil {
			return err
		}
		return uc.workUnits.Save(ctx, unit)
	})
}

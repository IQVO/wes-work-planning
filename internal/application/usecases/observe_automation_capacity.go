package usecases

import (
	"context"
	"time"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// AutomationCapacityOutcome says what ObserveAutomationCapacity did with one
// event.
type AutomationCapacityOutcome int

const (
	// AutomationCapacityApplied: the snapshot is now the stored one.
	AutomationCapacityApplied AutomationCapacityOutcome = iota
	// AutomationCapacityStale: a newer measured_at was already stored.
	AutomationCapacityStale
	// AutomationCapacityDuplicate: the CloudEvents id was already processed.
	AutomationCapacityDuplicate
)

func (o AutomationCapacityOutcome) String() string {
	switch o {
	case AutomationCapacityApplied:
		return "stored"
	case AutomationCapacityStale:
		return "dropped-older"
	default:
		return "duplicate"
	}
}

// ObserveAutomationCapacity applies material-flow-control's
// SubsystemCapacityChanged to the automation_capacity read model (ADR-0052):
// last write wins by measured_at per (kind, id), and the event id is claimed
// in the same unit of work (ADR-0028).
type ObserveAutomationCapacity struct {
	repo      ports.AutomationCapacityRepo
	processed ports.ProcessedEventRepo
	uow       ports.UnitOfWork
	metrics   ports.AutomationMetrics
}

func NewObserveAutomationCapacity(repo ports.AutomationCapacityRepo, processed ports.ProcessedEventRepo) *ObserveAutomationCapacity {
	return &ObserveAutomationCapacity{repo: repo, processed: processed}
}

// WithUnitOfWork brackets the processed-event claim and the upsert in one
// atomic scope.
func (uc *ObserveAutomationCapacity) WithUnitOfWork(u ports.UnitOfWork) *ObserveAutomationCapacity {
	uc.uow = u
	return uc
}

// WithMetrics attaches the telemetry port; optional.
func (uc *ObserveAutomationCapacity) WithMetrics(m ports.AutomationMetrics) *ObserveAutomationCapacity {
	uc.metrics = m
	return uc
}

type ObserveAutomationCapacityRequest struct {
	EventId    string
	Capacity   automation.Capacity
	ReceivedAt time.Time
}

func (uc *ObserveAutomationCapacity) Execute(ctx context.Context, req ObserveAutomationCapacityRequest) (AutomationCapacityOutcome, error) {
	stored := false
	duplicate, err := onceAtomically(ctx, uc.uow, uc.processed, req.EventId, req.ReceivedAt, func(ctx context.Context) error {
		var err error
		stored, err = uc.repo.Upsert(ctx, req.Capacity, req.EventId, req.ReceivedAt)
		return err
	})
	switch {
	case err != nil:
		return AutomationCapacityStale, err
	case duplicate:
		return AutomationCapacityDuplicate, nil
	case !stored:
		return AutomationCapacityStale, nil
	}
	if uc.metrics != nil {
		uc.metrics.CapacityObserved(ctx, req.Capacity.Binding())
	}
	return AutomationCapacityApplied, nil
}

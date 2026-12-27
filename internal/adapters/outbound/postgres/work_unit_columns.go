package postgres

import (
	"fmt"

	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// The per-work-kind columns of a work_units row, rehydrated onto the snapshot.

// countColumns rehydrates the count task of a COUNT row (ADR-0063) from its
// own columns plus the row's sku.
func countColumns(snap *workunit.Snapshot, row workUnitRow) error {
	if snap.WorkKind != workunit.WorkKindCount {
		return nil
	}
	count, err := workunit.NewCountWork(row.countTaskId, row.countBin, row.sku, row.countReason)
	if err != nil {
		return fmt.Errorf("rehydrate work unit %q: %w", row.id, err)
	}
	snap.Count = &count
	return nil
}

// packAwareColumns rehydrates the pick plan of a CASE_PICK / EACH_PICK row
// and the case break of a BREAK_CASE row (ADR-0045) from their own columns
// plus the row's sku and quantity; a corrupt unit or an incomplete value
// fails loud, like the other kinds.
func packAwareColumns(snap *workunit.Snapshot, row workUnitRow) error {
	if row.pickUnit != "" {
		plan, err := workunit.NewPickPlan(row.sku, row.quantity, row.pickUnit, row.pickFromBin)
		if err != nil {
			return fmt.Errorf("rehydrate work unit %q: %w", row.id, err)
		}
		if plan, err = plan.WithContainerID(row.pickContainerId); err != nil {
			return fmt.Errorf("rehydrate work unit %q: %w", row.id, err)
		}
		snap.Pick = &plan
	} else if snap.WorkKind.IsPickKind() {
		return fmt.Errorf("rehydrate work unit %q: %s row without its pick columns: %w", row.id, snap.WorkKind, workunit.ErrInvalidPickPlan)
	}
	if row.caseBreakLPN != "" {
		brk, err := workunit.NewCaseBreak(row.caseBreakLPN, row.sku, row.caseBreakLooseBin, row.caseBreakPickTaskId)
		if err != nil {
			return fmt.Errorf("rehydrate work unit %q: %w", row.id, err)
		}
		snap.CaseBreak = &brk
	} else if snap.WorkKind == workunit.WorkKindBreakCase {
		return fmt.Errorf("rehydrate work unit %q: BREAK_CASE row without its case break columns: %w", row.id, workunit.ErrInvalidCaseBreak)
	}
	return nil
}

// relocationColumn rehydrates the slot-plan move of a RELOCATE row.
func relocationColumn(snap *workunit.Snapshot, row workUnitRow) error {
	if row.relocationKind == "" {
		return nil
	}
	move, err := workunit.NewRelocationMove(row.relocationPlanId, row.relocationMoveSeq, row.relocationKind, row.fromSlot, row.toSlot)
	if err != nil {
		return fmt.Errorf("rehydrate work unit %q: %w", row.id, err)
	}
	snap.Relocation = &move
	return nil
}

// replenishmentColumns rehydrates the pick-face replenishment of a
// REPLENISH row (ADR-0042) from its own columns plus the row's sku and
// quantity; a corrupt priority or an incomplete move fails loud.
func replenishmentColumns(snap *workunit.Snapshot, row workUnitRow) error {
	if row.replenishmentPriority == "" {
		if snap.WorkKind == workunit.WorkKindReplenish {
			return fmt.Errorf("rehydrate work unit %q: REPLENISH row without its replenishment columns: %w", row.id, workunit.ErrInvalidReplenishmentMove)
		}
		return nil
	}
	move, err := workunit.NewReplenishmentMove(row.replenishmentRequestId, row.sku, row.replenishmentFromBin, row.replenishmentToBin, row.quantity, row.replenishmentPriority)
	if err != nil {
		return fmt.Errorf("rehydrate work unit %q: %w", row.id, err)
	}
	snap.Replenish = &move
	return nil
}

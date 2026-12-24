package usecases

import (
	"context"
	"fmt"
	"strings"

	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// PickSourceMode is PICK_SOURCE_MODE (ADR-0053): where an order line's pick
// plan comes from.
type PickSourceMode string

const (
	// PickSourceSlotplan (default) is today's behaviour: an order-driven
	// unit carries no pick plan; the event's allocations are ignored.
	PickSourceSlotplan PickSourceMode = "slotplan"
	// PickSourceAllocation builds a pick plan from the line's allocation
	// when it has exactly one: from_bin is the allocation's bin and the
	// container id is the allocation's container.
	PickSourceAllocation PickSourceMode = "allocation"
)

// ParsePickSourceMode parses the environment value; "" is the default.
func ParsePickSourceMode(v string) (PickSourceMode, error) {
	switch m := PickSourceMode(strings.ToLower(strings.TrimSpace(v))); m {
	case "", PickSourceSlotplan:
		return PickSourceSlotplan, nil
	case PickSourceAllocation:
		return m, nil
	default:
		return "", fmt.Errorf("unknown pick source mode %q (want slotplan or allocation)", v)
	}
}

// allocationPick is the pick plan of one line in allocation mode, or nil
// (today's plan-less unit). Only a line on the canonical PICK path, with
// exactly one allocation, gets one: a line over several totes or bins is
// phase 2 of ADR-0048 and counts pick_allocation_split_total; a line with
// no allocation counts pick_allocation_missing_total. It never fails the
// event: any doubt degrades to the legacy unit.
func (uc *ApplyOrderAllocated) allocationPick(line OrderAllocatedLine, canonicalPathId string) *workunit.PickPlan {
	if uc.pickSource != PickSourceAllocation || !strings.EqualFold(canonicalPathId, pickCanonicalPathId) {
		return nil
	}
	ctx := context.Background()
	switch len(line.Allocations) {
	case 0:
		if uc.pickMetrics != nil {
			uc.pickMetrics.AllocationMissing(ctx)
		}
		return nil
	case 1:
	default:
		if uc.pickMetrics != nil {
			uc.pickMetrics.AllocationSplit(ctx)
		}
		return nil
	}
	a := line.Allocations[0]
	plan, err := workunit.NewPickPlan(line.SKU, a.Quantity, workunit.PickUnitEach.String(), a.BinID)
	if err != nil {
		return nil
	}
	if withContainer, err := plan.WithContainerID(a.ContainerID); err == nil {
		plan = withContainer
	}
	return &plan
}

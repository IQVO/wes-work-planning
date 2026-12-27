package kafka

import (
	"time"
)

// shiftPlanCommittedData is Workforce Management's ShiftPlanCommitted
// payload — a DIFFERENT model from this service's own ShiftPlan aggregate.
//
// ScheduledShiftId is the additive, OPTIONAL id of the workforce-scheduling
// shift (ADR-0058), sent next to the legacy ShiftId. Neither is stored or
// forwarded: the labor-plan view is keyed by PathId. The field exists to
// document the key and to keep its tolerance testable: it accepts any JSON
// value, records only that the key was present, copies and keeps none of the
// value, and is omitted on marshal when absent (omitzero), so a message the legacy fields alone accept is never stopped by this key (a typed
// string would fail the whole decode on a number or an object and send the
// message to the DLQ). Only a document nested beyond the decoder's depth limit
// is refused, at the envelope, as it is for any key.
type shiftPlanCommittedData struct {
	BuildingId       string   `json:"building_id"`
	ShiftId          string   `json:"shift_id"`
	ScheduledShiftId seenJSON `json:"scheduled_shift_id,omitzero"`
	PathId           string   `json:"path_id"`
	PlannedHeads     int      `json:"planned_heads"`
	PlannedRate      float64  `json:"planned_rate"`
	PlannedHours     float64  `json:"planned_hours"`
}

// seenJSON accepts any JSON value and keeps only that it was there:
// encoding/json hands UnmarshalJSON a slice of its own buffer, so the value
// is neither copied nor retained, as an unknown key would not be.
type seenJSON struct{ present bool }

func (s *seenJSON) UnmarshalJSON([]byte) error {
	s.present = true
	return nil
}

// inventoryEventData is shared by StockReserved and ReservationRevoked.
type inventoryEventData struct {
	SKU       string `json:"sku"`
	Quantity  int    `json:"quantity"`
	DemandRef string `json:"demand_ref"`
}

// taskCompletedData is fulfillment-execution's TaskCompleted payload (the
// CloudEvents `data` object). TaskType (PICK, PACK, SLAM, REBIN) is optional
// on the wire and read only for logging: it explains why a completion names
// a work unit this context never planned (a PACK task fulfillment-execution
// created itself during rebin consolidation carries the ORDER id).
type taskCompletedData struct {
	TaskId     string `json:"task_id"`
	StationId  string `json:"station_id"`
	WorkUnitId string `json:"work_unit_id"`
	TaskType   string `json:"task_type,omitempty"`
}

// pickShortReportedData is the part of fulfillment-execution's
// PickShortReported payload this context reads. work_unit_id names the unit;
// without it order_ref and line_no identify it (ADR-0062).
type pickShortReportedData struct {
	TaskId     string `json:"task_id"`
	WorkUnitId string `json:"work_unit_id,omitempty"`
	OrderRef   string `json:"order_ref,omitempty"`
	LineNo     int    `json:"line_no,omitempty"`
}

// orderAllocatedData is order-management's OrderAllocated /
// OrderPartiallyAllocated payload — both event types share this identical
// shape, since both mean "these lines are ready to enqueue". SiteId is the
// additive, OPTIONAL top-level fulfillment site of the order (ADR-0048):
// absent or empty on payloads that predate it, which decodes as "" and
// behaves exactly as before — the site is an enrichment, never a gate.
type orderAllocatedData struct {
	OrderId     string          `json:"order_id"`
	SiteId      string          `json:"site_id,omitempty"`
	PromiseDate time.Time       `json:"promise_date"`
	Lines       []orderLineData `json:"lines"`
}

// orderLineData is one allocated-and-released order line within an
// OrderAllocated/OrderPartiallyAllocated payload.
type orderLineData struct {
	LineNo   int    `json:"line_no"`
	SKU      string `json:"sku"`
	PathId   string `json:"path_id"`
	GiftWrap bool   `json:"gift_wrap"`
	// Allocations is order-management's additive, OPTIONAL member (its
	// ADR 0058): absent decodes as none and behaves exactly as before.
	Allocations []orderLineAllocationData `json:"allocations,omitempty"`
}

// orderLineAllocationData is one lines[].allocations entry.
type orderLineAllocationData struct {
	BinID       string `json:"bin_id"`
	ContainerID string `json:"container_id,omitempty"`
	Quantity    int    `json:"quantity"`
}

// workDemandReleasedData is network-inventory-planning's
// WorkDemandReleased payload (the CloudEvents `data` object), mirrored
// read-only from the producer's contract: one released transfer demand
// leg, becoming one WorkUnit via ApplyWorkDemandReleased (ADR-0033).
type workDemandReleasedData struct {
	DemandId    string    `json:"demand_id"`
	WorkKind    string    `json:"work_kind"`
	TransferRef string    `json:"transfer_ref"`
	PathId      string    `json:"path_id"`
	SiteId      string    `json:"site_id"`
	CPT         time.Time `json:"cpt"`
	SKU         string    `json:"sku"`
	Quantity    int       `json:"quantity"`
}

// slotPlanApprovedData is slotting-optimization's SlotPlanApproved payload
// (the CloudEvents `data` object), mirrored read-only from the producer's
// apis/asyncapi.yaml (SlotPlanApprovedEvent): only the fields this context
// plans from. `assignments` (the full forward map) is not needed: the moves
// are what changes on the floor (ADR-0040).
type slotPlanApprovedData struct {
	PlanId           string             `json:"plan_id"`
	SiteId           string             `json:"site_id"`
	ApprovedAt       time.Time          `json:"approved_at"`
	SupersedesPlanId string             `json:"supersedes_plan_id,omitempty"`
	Moves            []slotPlanMoveData `json:"moves"`
}

// slotPlanMoveData is one SlotMove: kind Assign | Relocate | Vacate; a
// Vacate omits to_slot and an Assign omits from_slot.
type slotPlanMoveData struct {
	SKU      string `json:"sku"`
	FromSlot string `json:"from_slot,omitempty"`
	ToSlot   string `json:"to_slot,omitempty"`
	Kind     string `json:"kind"`
}

package kafka

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// ADR-0053: order-management's additive lines[].allocations (ADR 0058) is
// decoded by the Consumer and handed to the use case; with the default
// PICK_SOURCE_MODE the unit stays plan-less.

func TestHandleOrderManagementEvent_DecodesAllocations(t *testing.T) {
	f := newOrderManagementFixture()
	f.consumer.applyOrderAllocated.WithPickSource(usecases.PickSourceAllocation)
	lines := []orderLineData{{LineNo: 1, SKU: "SKU-1", PathId: "pick-a", Allocations: []orderLineAllocationData{
		{BinID: "AS-BIN-1", ContainerID: "TOTE-0001", Quantity: 5}}}}
	env := orderAllocatedEnvelope(t, "evt-alloc-1", cloudevents.TypeOrderAllocated, "order-al", lines)
	if err := f.consumer.handleOrderManagementEvent(context.Background(), env); err != nil {
		t.Fatalf("handle: %v", err)
	}
	unit, err := f.workUnits.FindById(context.Background(), "order-al-line-1")
	if err != nil {
		t.Fatal(err)
	}
	plan, ok := unit.Pick()
	if !ok || plan.FromBin != "AS-BIN-1" || plan.ContainerID != "TOTE-0001" || plan.Quantity != 5 {
		t.Fatalf("plan = %+v ok=%v", plan, ok)
	}
}

func TestHandleOrderManagementEvent_AllocationsIgnoredByDefault(t *testing.T) {
	f := newOrderManagementFixture()
	lines := []orderLineData{{LineNo: 1, SKU: "SKU-1", PathId: "pick-a", Allocations: []orderLineAllocationData{
		{BinID: "AS-BIN-1", ContainerID: "TOTE-0001", Quantity: 5}}}}
	env := orderAllocatedEnvelope(t, "evt-alloc-2", cloudevents.TypeOrderAllocated, "order-al2", lines)
	if err := f.consumer.handleOrderManagementEvent(context.Background(), env); err != nil {
		t.Fatalf("handle: %v", err)
	}
	unit, _ := f.workUnits.FindById(context.Background(), "order-al2-line-1")
	if _, ok := unit.Pick(); ok {
		t.Fatal("default mode must stay plan-less")
	}
}

// The producer's pinned spec documents the member this consumer reads, on
// the line schema of the two types this consumer declares.
func TestPinnedOrderSpecDocumentsLineAllocations(t *testing.T) {
	raw, err := os.ReadFile(pinnedOrderSpec)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"ReleasedLineAllocation", "bin_id", "container_id"} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("pinned order-management spec no longer documents %q", want)
		}
	}
}

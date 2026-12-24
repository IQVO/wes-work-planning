package usecases_test

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0053: PICK_SOURCE_MODE. slotplan (default) is today's behaviour: an
// order unit stays plan-less whatever the event carries. allocation turns a
// line with EXACTLY ONE allocation into a pick plan sourced from it.

type countingPickMetrics struct{ split, missing int }

func (m *countingPickMetrics) AllocationSplit(context.Context)   { m.split++ }
func (m *countingPickMetrics) AllocationMissing(context.Context) { m.missing++ }

func applyWithAllocations(t *testing.T, mode usecases.PickSourceMode, m *countingPickMetrics, lines ...usecases.OrderAllocatedLine) fixture {
	t.Helper()
	f := newFixture()
	uc := usecases.NewApplyOrderAllocated(
		usecases.NewEnqueueWorkUnit(f.workUnits, f.pools, f.publisher, f.clock),
		memory.NewProcessedEventRepo(), orderSiteCatalogue()).WithPickSource(mode)
	if m != nil {
		uc = uc.WithPickSourceMetrics(m)
	}
	_, err := uc.Execute(context.Background(), usecases.ApplyOrderAllocatedRequest{
		EventId: "evt-ps-1", OccurredAt: f.clock.Now(), OrderId: "ord-ps", SiteId: "WH1",
		PromiseDate: f.clock.Now().Add(15 * time.Hour), Lines: lines,
	})
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	return f
}

func unitOf(t *testing.T, f fixture, id string) *workunit.WorkUnit {
	t.Helper()
	u, err := f.workUnits.FindById(context.Background(), id)
	if err != nil {
		t.Fatalf("FindById %s: %v", id, err)
	}
	return u
}

func oneAlloc() []usecases.OrderLineAllocation {
	return []usecases.OrderLineAllocation{{BinID: "AS-BIN-1", ContainerID: "TOTE-0001", Quantity: 3}}
}

func TestPickSource_SlotplanIgnoresAllocations(t *testing.T) {
	f := applyWithAllocations(t, usecases.PickSourceSlotplan, nil,
		usecases.OrderAllocatedLine{LineNo: 1, SKU: "SKU-1", PathId: "pick-a", Allocations: oneAlloc()})
	if _, ok := unitOf(t, f, "ord-ps-line-1").Pick(); ok {
		t.Fatal("default mode must stay plan-less (legacy unchanged)")
	}
}

func TestPickSource_AllocationSingleToteBuildsPlan(t *testing.T) {
	f := applyWithAllocations(t, usecases.PickSourceAllocation, nil,
		usecases.OrderAllocatedLine{LineNo: 1, SKU: "SKU-1", PathId: "pick-a", Allocations: oneAlloc()})
	plan, ok := unitOf(t, f, "ord-ps-line-1").Pick()
	if !ok {
		t.Fatal("a single-allocation line must carry a pick plan")
	}
	if plan.FromBin != "AS-BIN-1" || plan.ContainerID != "TOTE-0001" || plan.Quantity != 3 || plan.SKU != "SKU-1" || plan.Unit != workunit.PickUnitEach {
		t.Fatalf("plan = %+v", plan)
	}
}

func TestPickSource_AllocationSingleWithoutContainer(t *testing.T) {
	f := applyWithAllocations(t, usecases.PickSourceAllocation, nil,
		usecases.OrderAllocatedLine{LineNo: 1, SKU: "SKU-1", PathId: "pick-a",
			Allocations: []usecases.OrderLineAllocation{{BinID: "FWD-1", Quantity: 2}}})
	plan, ok := unitOf(t, f, "ord-ps-line-1").Pick()
	if !ok || plan.FromBin != "FWD-1" || plan.ContainerID != "" {
		t.Fatalf("plan = %+v ok=%v, want from_bin FWD-1 and no container", plan, ok)
	}
}

func TestPickSource_AllocationSplitAndMissingStayPlanless(t *testing.T) {
	m := &countingPickMetrics{}
	f := applyWithAllocations(t, usecases.PickSourceAllocation, m,
		usecases.OrderAllocatedLine{LineNo: 1, SKU: "SKU-1", PathId: "pick-a", Allocations: []usecases.OrderLineAllocation{
			{BinID: "B1", ContainerID: "T1", Quantity: 1}, {BinID: "B2", ContainerID: "T2", Quantity: 1}}},
		usecases.OrderAllocatedLine{LineNo: 2, SKU: "SKU-2", PathId: "pick-a"})
	for _, id := range []string{"ord-ps-line-1", "ord-ps-line-2"} {
		if _, ok := unitOf(t, f, id).Pick(); ok {
			t.Errorf("%s: a split or allocation-less line keeps today's plan-less unit", id)
		}
	}
	if m.split != 1 || m.missing != 1 {
		t.Fatalf("counters split=%d missing=%d, want 1 and 1", m.split, m.missing)
	}
}

func TestPickSource_AllocationOffThePickPathStaysPlanless(t *testing.T) {
	f := newFixture()
	uc := usecases.NewApplyOrderAllocated(
		usecases.NewEnqueueWorkUnit(f.workUnits, f.pools, f.publisher, f.clock),
		memory.NewProcessedEventRepo(), pickAndPackCatalogue()).WithPickSource(usecases.PickSourceAllocation)
	_, err := uc.Execute(context.Background(), usecases.ApplyOrderAllocatedRequest{
		EventId: "evt-ps-2", OccurredAt: f.clock.Now(), OrderId: "ord-pk", PromiseDate: f.clock.Now().Add(15 * time.Hour),
		Lines: []usecases.OrderAllocatedLine{{LineNo: 1, SKU: "SKU-1", PathId: "pack-a", Allocations: oneAlloc()}},
	})
	if err != nil {
		t.Fatalf("a non-PICK path must never fail the event: %v", err)
	}
	if _, ok := unitOf(t, f, "ord-pk-line-1").Pick(); ok {
		t.Fatal("a pick plan is only built for the PICK path")
	}
}

func TestParsePickSourceMode(t *testing.T) {
	for _, c := range []struct {
		in   string
		want usecases.PickSourceMode
	}{{"", usecases.PickSourceSlotplan}, {" slotplan ", usecases.PickSourceSlotplan}, {"allocation", usecases.PickSourceAllocation}} {
		got, err := usecases.ParsePickSourceMode(c.in)
		if err != nil || got != c.want {
			t.Errorf("ParsePickSourceMode(%q) = %v, %v; want %v", c.in, got, err, c.want)
		}
	}
	if _, err := usecases.ParsePickSourceMode("on"); err == nil {
		t.Error("an unknown mode must be refused")
	}
}

func pickAndPackCatalogue() *pathcatalog.Catalogue {
	return pathcatalog.New([]pathcatalog.PathDefinition{{Id: "PICK", MatchPrefix: "pick"}, {Id: "PACK", MatchPrefix: "pack"}})
}

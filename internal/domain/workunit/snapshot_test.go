package workunit

import (
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// fullSnapshot is a persisted shape with every optional move/plan present
// and a Completed lifecycle, so Rehydrate has something to copy on every
// branch.
func fullSnapshot(t *testing.T) Snapshot {
	t.Helper()
	pathId, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	releasedAt := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	completedAt := releasedAt.Add(time.Minute)
	return Snapshot{
		ID: "wu-9", PathId: pathId, CPT: shared.NewCPT(releasedAt.Add(-time.Hour)), Reference: "ref-9",
		SKU: "SKU-9", GiftWrap: true, TransferRef: "tr-1", WorkKind: WorkKindRelocate, SiteId: "WH1",
		Quantity: 7, LineNo: 3, BlockedBy: "wu-8", State: Completed,
		ReleasedAt: &releasedAt, CompletedAt: &completedAt,
		Relocation: &RelocationMove{PlanId: "plan-1", Kind: RelocationKindRelocate, FromSlot: "A-01", ToSlot: "B-01"},
		Replenish:  &ReplenishmentMove{RequestId: "req-1", SKU: "SKU-9", FromBin: "R-01", ToBin: "F-01", Quantity: 7, Priority: ReplenishmentPriorityNormal},
		Pick:       &PickPlan{SKU: "SKU-9", Quantity: 7, Unit: PickUnitCase, FromBin: "F-01"},
		CaseBreak:  &CaseBreak{LPN: "LPN-1", SKU: "SKU-9", LooseBin: "F-01", PickTaskId: "task-1"},
	}
}

func TestRehydrate_RestoresEveryScalarAttribute(t *testing.T) {
	s := fullSnapshot(t)
	w := Rehydrate(s)
	for _, a := range []struct {
		name string
		got  any
		want any
	}{
		{"id", w.Id(), s.ID},
		{"path", w.PathId(), s.PathId},
		{"cpt", w.CPT(), s.CPT},
		{"reference", w.Reference(), s.Reference},
		{"sku", w.SKU(), s.SKU},
		{"gift wrap", w.GiftWrap(), s.GiftWrap},
		{"transfer ref", w.TransferRef(), s.TransferRef},
		{"work kind", w.WorkKind(), s.WorkKind},
		{"site", w.SiteId(), s.SiteId},
		{"quantity", w.Quantity(), s.Quantity},
		{"line", w.LineNo(), s.LineNo},
		{"blocked by", w.BlockedBy(), s.BlockedBy},
		{"state", w.State(), s.State},
	} {
		if a.got != a.want {
			t.Fatalf("%s = %v, want %v", a.name, a.got, a.want)
		}
	}
	if w.ReleasedAt() != s.ReleasedAt {
		t.Fatalf("released at = %v, want %v", w.ReleasedAt(), s.ReleasedAt)
	}
	if w.CompletedAt() != s.CompletedAt {
		t.Fatalf("completed at = %v, want %v", w.CompletedAt(), s.CompletedAt)
	}
	if w.CancelledAt() != nil {
		t.Fatalf("a Completed unit has no cancellation time, got %v", w.CancelledAt())
	}
}

func TestRehydrate_CopiesEveryOptionalMove(t *testing.T) {
	s := fullSnapshot(t)
	w := Rehydrate(s)
	if m, ok := w.Relocation(); !ok || m != *s.Relocation {
		t.Fatalf("relocation = %+v ok=%v, want %+v", m, ok, *s.Relocation)
	}
	if m, ok := w.Replenishment(); !ok || m != *s.Replenish {
		t.Fatalf("replenishment = %+v ok=%v, want %+v", m, ok, *s.Replenish)
	}
	if p, ok := w.Pick(); !ok || p != *s.Pick {
		t.Fatalf("pick = %+v ok=%v, want %+v", p, ok, *s.Pick)
	}
	if b, ok := w.CaseBreak(); !ok || b != *s.CaseBreak {
		t.Fatalf("case break = %+v ok=%v, want %+v", b, ok, *s.CaseBreak)
	}
}

// A repository may reuse the snapshot it handed over, so the aggregate owns
// its own copy of each move: a later change to the snapshot must not reach
// the rehydrated unit.
func TestRehydrate_OwnsItsCopies(t *testing.T) {
	s := fullSnapshot(t)
	w := Rehydrate(s)
	s.Relocation.PlanId, s.Replenish.RequestId, s.Pick.SKU, s.CaseBreak.LPN = "changed", "changed", "changed", "changed"
	if m, _ := w.Relocation(); m.PlanId != "plan-1" {
		t.Fatalf("the relocation aliases the snapshot: %+v", m)
	}
	if m, _ := w.Replenishment(); m.RequestId != "req-1" {
		t.Fatalf("the replenishment aliases the snapshot: %+v", m)
	}
	if p, _ := w.Pick(); p.SKU != "SKU-9" {
		t.Fatalf("the pick aliases the snapshot: %+v", p)
	}
	if b, _ := w.CaseBreak(); b.LPN != "LPN-1" {
		t.Fatalf("the case break aliases the snapshot: %+v", b)
	}
}

func TestRehydrate_WithoutOptionalMovesStaysWithout(t *testing.T) {
	w := Rehydrate(Snapshot{ID: "wu-1", Reference: "ref-1"})
	if _, ok := w.Relocation(); ok {
		t.Fatal("a snapshot without a relocation must not rehydrate one")
	}
	if _, ok := w.Replenishment(); ok {
		t.Fatal("a snapshot without a replenishment must not rehydrate one")
	}
	if _, ok := w.Pick(); ok {
		t.Fatal("a snapshot without a pick plan must not rehydrate one")
	}
	if _, ok := w.CaseBreak(); ok {
		t.Fatal("a snapshot without a case break must not rehydrate one")
	}
	if w.State() != Pending || w.WorkKind() != "" || w.ReleasedAt() != nil {
		t.Fatalf("an empty snapshot must come back as a plain Pending unit: state=%v kind=%q released=%v",
			w.State(), w.WorkKind(), w.ReleasedAt())
	}
}

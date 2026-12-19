package workunit

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// lpnOracle is a deliberately naive licence-plate check: 1..64 bytes, each a letter, digit,
// '.', '_' or '-'.
func lpnOracle(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-'
		if !ok {
			return false
		}
	}
	return true
}

// drawLPNLike draws licence-plate-shaped strings around the 64-character limit, with
// padding and an occasional illegal character.
func drawLPNLike(t *rapid.T, label string) string {
	n := rapid.SampledFrom([]int{0, 1, 2, 63, 64, 65}).Draw(t, label+"Len")
	body := strings.Repeat("A", n)
	if n > 0 && rapid.Bool().Draw(t, label+"Bad") {
		bad := rapid.SampledFrom([]string{" ", "/", "é", "\x00", "#"}).Draw(t, label+"Char")
		pos := rapid.IntRange(0, n-1).Draw(t, label+"Pos")
		body = body[:pos] + bad + body[pos+1:]
	}
	pad := rapid.SampledFrom([]string{"", " ", "\t"}).Draw(t, label+"Pad")
	return pad + body + pad
}

// TestPickPlanContainerIDProp: against the naive oracle, WithContainerID accepts exactly a
// blank id (no container) or a trimmed 1-64 character licence plate, stores it trimmed and
// leaves the rest of the plan alone; a refused id is ErrInvalidPickPlan.
func TestPickPlanContainerIDProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		plan, err := NewPickPlan("SKU-1", rapid.IntRange(1, 5).Draw(t, "qty"), "EACH", "A-1")
		if err != nil {
			t.Fatal(err)
		}
		raw := drawLPNLike(t, "id")
		id := strings.TrimSpace(raw)
		got, err := plan.WithContainerID(raw)
		if id == "" || lpnOracle(id) {
			want := plan
			want.ContainerID = id
			if err != nil || got != want {
				t.Fatalf("WithContainerID(%q) = %+v, %v; want %+v", raw, got, err, want)
			}
			return
		}
		if !errors.Is(err, ErrInvalidPickPlan) || got != (PickPlan{}) {
			t.Fatalf("WithContainerID(%q) = %+v, %v; want ErrInvalidPickPlan", raw, got, err)
		}
	})
}

// TestCaseBreakProp: NewCaseBreak accepts exactly an oracle-valid trimmed lpn with a non-blank
// sku, loose bin and pick task id, and stores every field trimmed; anything else is
// ErrInvalidCaseBreak.
func TestCaseBreakProp(t *testing.T) {
	field := rapid.SampledFrom([]string{"", " ", "x", " x "})
	rapid.Check(t, func(t *rapid.T) {
		lpn := drawLPNLike(t, "lpn")
		sku, bin, task := field.Draw(t, "sku"), field.Draw(t, "bin"), field.Draw(t, "task")
		got, err := NewCaseBreak(lpn, sku, bin, task)
		valid := lpnOracle(strings.TrimSpace(lpn)) && strings.TrimSpace(sku) != "" && strings.TrimSpace(bin) != "" && strings.TrimSpace(task) != ""
		if !valid {
			if !errors.Is(err, ErrInvalidCaseBreak) {
				t.Fatalf("NewCaseBreak(%q, %q, %q, %q) = %+v, %v; want ErrInvalidCaseBreak", lpn, sku, bin, task, got, err)
			}
			return
		}
		want := CaseBreak{LPN: strings.TrimSpace(lpn), SKU: "x", LooseBin: "x", PickTaskId: "x"}
		if err != nil || got != want {
			t.Fatalf("NewCaseBreak(%q, %q, %q, %q) = %+v, %v; want %+v", lpn, sku, bin, task, got, err, want)
		}
	})
}

// TestPickPlanProp: NewPickPlan accepts exactly a non-blank sku, a quantity of at least 1 and
// the unit EACH or CASE (after trimming); WithPick makes the plan the single source of the
// unit's sku, quantity and kind.
func TestPickPlanProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		sku := rapid.SampledFrom([]string{"", " ", "SKU-1", " SKU-1 "}).Draw(t, "sku")
		qty := rapid.IntRange(-1, 3).Draw(t, "qty")
		unit := rapid.SampledFrom([]string{"EACH", "CASE", " CASE ", "each", "PALLET", ""}).Draw(t, "unit")
		plan, err := NewPickPlan(sku, qty, unit, " A-1 ")
		u := strings.TrimSpace(unit)
		switch {
		case u != "EACH" && u != "CASE":
			if !errors.Is(err, ErrUnknownPickUnit) {
				t.Fatalf("unit %q: %v, want ErrUnknownPickUnit", unit, err)
			}
		case strings.TrimSpace(sku) == "" || qty < 1:
			if !errors.Is(err, ErrInvalidPickPlan) {
				t.Fatalf("sku %q qty %d: %v, want ErrInvalidPickPlan", sku, qty, err)
			}
		default:
			checkPickPlanAccepted(t, plan, err, u, qty)
		}
	})
}

func mustPropPath(t *rapid.T) shared.PathId {
	pid, err := shared.NewPathId("PICK")
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func cptAtPropNow() shared.CPT { return shared.NewCPT(propNow) }

func checkPickPlanAccepted(t *rapid.T, plan PickPlan, err error, unit string, qty int) {
	if err != nil || plan.SKU != "SKU-1" || plan.Quantity != qty || string(plan.Unit) != unit || plan.FromBin != "A-1" {
		t.Fatalf("accepted plan %+v, %v", plan, err)
	}
	pid := mustPropPath(t)
	w, err := NewWorkUnit("wu", pid, cptAtPropNow(), "ref", WithSKU("OTHER"), WithPick(plan))
	if err != nil {
		t.Fatal(err)
	}
	wantKind := WorkKindEachPick
	if unit == "CASE" {
		wantKind = WorkKindCasePick
	}
	if got, ok := w.Pick(); !ok || got != plan || w.SKU() != "SKU-1" || w.Quantity() != qty || w.WorkKind() != wantKind {
		t.Fatalf("WithPick: pick=%+v sku=%q qty=%d kind=%q", got, w.SKU(), w.Quantity(), w.WorkKind())
	}
}

package pickload_test

import (
	"errors"
	"testing"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/pickload"
	"github.com/claudioed/wes-work-planning/internal/domain/productclassificationview"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// drawPackFacts draws a pack level or none: unknown/partial sizes, 0..3 units per pack.
// Sizes stay in a realistic range (a pallet is a few metres, a tonne): see PBT.md for the
// overflow observation on unbounded dimensions.
func drawPackFacts(t *rapid.T, label string) *productclassificationview.PackFacts {
	if rapid.IntRange(0, 4).Draw(t, label+"Nil") == 0 {
		return nil
	}
	side := rapid.SampledFrom([]int{0, 1, 7, 400, 5000})
	return &productclassificationview.PackFacts{
		UnitsPerPack: rapid.IntRange(-1, 3).Draw(t, label+"Upp"),
		Dims: productclassificationview.Dims{
			LengthMm: side.Draw(t, label+"L"), WidthMm: side.Draw(t, label+"W"), HeightMm: side.Draw(t, label+"H"),
			WeightG: rapid.SampledFrom([]int{0, 1, 900, 1_000_000}).Draw(t, label+"G"),
		},
	}
}

func knownCube(d productclassificationview.Dims) (int64, bool) {
	if d.LengthMm < 1 || d.WidthMm < 1 || d.HeightMm < 1 {
		return 0, false
	}
	return int64(d.LengthMm) * int64(d.WidthMm) * int64(d.HeightMm), true
}

// estimateOracle is the ADR-0045 rule spelled out case by case.
func estimateOracle(unit workunit.PickUnit, eaches int, v productclassificationview.ProductClassificationView) (pickload.Load, error) {
	if eaches < 1 {
		return pickload.Load{}, pickload.ErrInvalidQuantity
	}
	var per productclassificationview.PackFacts
	handles := eaches
	switch unit {
	case workunit.PickUnitCase:
		if v.Case == nil || v.Case.UnitsPerPack < 1 {
			return pickload.Load{}, pickload.ErrNoActiveCaseLevel
		}
		if eaches%v.Case.UnitsPerPack != 0 {
			return pickload.Load{}, pickload.ErrNotCaseMultiple
		}
		per, handles = *v.Case, eaches/v.Case.UnitsPerPack
	case workunit.PickUnitEach:
		if v.Each != nil {
			per = *v.Each
		}
	default:
		return pickload.Load{}, workunit.ErrUnknownPickUnit
	}
	l := pickload.Load{Unit: unit, Eaches: eaches, Handles: handles}
	if cube, ok := knownCube(per.Dims); ok {
		l.CubeMm3, l.CubeKnown = cube*int64(handles), true
	}
	if per.Dims.WeightG > 0 {
		l.WeightG, l.WeightKnown = int64(per.Dims.WeightG)*int64(handles), true
	}
	return l, nil
}

// TestEstimateProp: Estimate agrees with a case-by-case oracle of ADR-0045 (result and error
// identity), and a refused estimate is the zero Load.
func TestEstimateProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		unit := workunit.PickUnit(rapid.SampledFrom([]string{"EACH", "CASE", "PALLET", ""}).Draw(t, "unit"))
		eaches := rapid.IntRange(-1, 13).Draw(t, "eaches")
		v := productclassificationview.ProductClassificationView{SKU: "SKU-1", Each: drawPackFacts(t, "each"), Case: drawPackFacts(t, "case")}
		got, err := pickload.Estimate(unit, eaches, v)
		want, wantErr := estimateOracle(unit, eaches, v)
		if wantErr != nil {
			if !errors.Is(err, wantErr) || got != (pickload.Load{}) {
				t.Fatalf("Estimate(%s, %d) = %+v, %v; want %v", unit, eaches, got, err, wantErr)
			}
			return
		}
		if err != nil || got != want {
			t.Fatalf("Estimate(%s, %d) = %+v, %v; want %+v", unit, eaches, got, err, want)
		}
	})
}

// TestEstimateScalesProp (metamorphic): picking k times the eaches gives k times the handles,
// cube and weight, with the same known flags, and the handles always times the units per
// handle give back the eaches.
func TestEstimateScalesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		unit := rapid.SampledFrom([]workunit.PickUnit{workunit.PickUnitEach, workunit.PickUnitCase}).Draw(t, "unit")
		v := productclassificationview.ProductClassificationView{SKU: "SKU-1", Each: drawPackFacts(t, "each"), Case: drawPackFacts(t, "case")}
		base := rapid.IntRange(1, 12).Draw(t, "base")
		k := rapid.IntRange(1, 5).Draw(t, "k")
		one, err1 := pickload.Estimate(unit, base, v)
		many, errK := pickload.Estimate(unit, base*k, v)
		if err1 != nil {
			return // a refused base can become a whole number of cases at k*base
		}
		if errK != nil {
			t.Fatalf("Estimate(%s, %d) refused after %d was accepted: %v", unit, base*k, base, errK)
		}
		perHandle := 1
		if unit == workunit.PickUnitCase {
			perHandle = v.Case.UnitsPerPack
		}
		k64 := int64(k)
		if many.Handles != one.Handles*k || many.CubeMm3 != one.CubeMm3*k64 || many.WeightG != one.WeightG*k64 ||
			many.CubeKnown != one.CubeKnown || many.WeightKnown != one.WeightKnown || many.Handles*perHandle != many.Eaches {
			t.Fatalf("x%d: %+v from %+v", k, many, one)
		}
	})
}

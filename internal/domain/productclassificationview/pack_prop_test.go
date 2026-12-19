package productclassificationview_test

import (
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/wes-work-planning/internal/domain/productclassificationview"
)

func drawDims(t *rapid.T, label string) productclassificationview.Dims {
	side := rapid.SampledFrom([]int{-1, 0, 1, 2, 300, 4000})
	return productclassificationview.Dims{
		LengthMm: side.Draw(t, label+"L"), WidthMm: side.Draw(t, label+"W"), HeightMm: side.Draw(t, label+"H"),
		WeightG: rapid.IntRange(-1, 5000).Draw(t, label+"G"),
	}
}

// TestDimsCubeProp: a size is known exactly when all three sides are positive; the cube is
// then their product (never negative, independent of the order of the sides) and 0 otherwise.
func TestDimsCubeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		d := drawDims(t, "d")
		known := d.LengthMm > 0 && d.WidthMm > 0 && d.HeightMm > 0
		if d.Known() != known {
			t.Fatalf("%+v Known = %v", d, d.Known())
		}
		want := int64(0)
		if known {
			want = int64(d.LengthMm) * int64(d.WidthMm) * int64(d.HeightMm)
		}
		rot := productclassificationview.Dims{LengthMm: d.HeightMm, WidthMm: d.LengthMm, HeightMm: d.WidthMm, WeightG: d.WeightG}
		if d.CubeMm3() != want || d.CubeMm3() < 0 || rot.CubeMm3() != d.CubeMm3() {
			t.Fatalf("%+v cube = %d (rotated %d), want %d", d, d.CubeMm3(), rot.CubeMm3(), want)
		}
		f := productclassificationview.PackFacts{Dims: d}
		if f.CubeMm3() != want || f.WeightG() != d.WeightG {
			t.Fatalf("PackFacts cube/weight = %d/%d, want %d/%d", f.CubeMm3(), f.WeightG(), want, d.WeightG)
		}
	})
}

// TestPackLevelRecordFactsProp: Facts uses the measured size exactly when it is known (and says
// so), else the declared one, and copies level, GTIN and units per pack; a record is active
// exactly while it has no effective-to time.
func TestPackLevelRecordFactsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		rec := productclassificationview.PackLevelRecord{
			SKU:          "SKU-1",
			Level:        rapid.SampledFrom([]productclassificationview.PackLevel{"EACH", "CASE", "PALLET"}).Draw(t, "level"),
			GTIN:         rapid.SampledFrom([]string{"", "24006381333935"}).Draw(t, "gtin"),
			UnitsPerPack: rapid.IntRange(0, 24).Draw(t, "upp"),
			Declared:     drawDims(t, "declared"),
			Measured:     drawDims(t, "measured"),
		}
		if rapid.Bool().Draw(t, "ended") {
			rec.EffectiveTo = time.Date(2026, 10, 6, 21, 0, 0, 0, time.UTC)
		}
		f := rec.Facts()
		wantDims, wantMeasured := rec.Declared, false
		if rec.Measured.LengthMm > 0 && rec.Measured.WidthMm > 0 && rec.Measured.HeightMm > 0 {
			wantDims, wantMeasured = rec.Measured, true
		}
		want := productclassificationview.PackFacts{Level: rec.Level, GTIN: rec.GTIN, UnitsPerPack: rec.UnitsPerPack, Dims: wantDims, Measured: wantMeasured}
		if f != want {
			t.Fatalf("Facts of %+v = %+v, want %+v", rec, f, want)
		}
		if rec.Active() != rec.EffectiveTo.IsZero() {
			t.Fatalf("Active = %v with effective_to %v", rec.Active(), rec.EffectiveTo)
		}
	})
}

// TestPackLevelAndTagsProp: exactly the four documented pack levels are valid (case-sensitive),
// and HasTag agrees with a linear scan of the tags.
func TestPackLevelAndTagsProp(t *testing.T) {
	levels := []string{"EACH", "INNER", "CASE", "PALLET"}
	rapid.Check(t, func(t *rapid.T) {
		l := rapid.SampledFrom([]string{"EACH", "INNER", "CASE", "PALLET", "", "each", "BOX", " CASE"}).Draw(t, "level")
		if productclassificationview.PackLevel(l).Valid() != slices.Contains(levels, l) {
			t.Fatalf("PackLevel(%q).Valid() = %v", l, productclassificationview.PackLevel(l).Valid())
		}
		tag := rapid.SampledFrom([]string{"Hazmat", "Fragile", "hazmat", ""}).Draw(t, "tag")
		tags := rapid.SliceOfN(rapid.SampledFrom([]string{"Hazmat", "Fragile", "Cold", ""}), 0, 4).Draw(t, "tags")
		v := productclassificationview.ProductClassificationView{SKU: "SKU-1", HandlingTags: tags}
		if v.HasTag(tag) != slices.Contains(tags, tag) {
			t.Fatalf("HasTag(%q) on %v = %v", tag, tags, v.HasTag(tag))
		}
	})
}

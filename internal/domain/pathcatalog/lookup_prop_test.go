package pathcatalog

import (
	"errors"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

// longestMatch is the naive oracle: the longest matching prefix wins, the first of equals.
func longestMatch(defs []PathDefinition, id string) *PathDefinition {
	var want *PathDefinition
	lid := strings.ToLower(id)
	for i, d := range defs {
		p := strings.ToLower(d.MatchPrefix)
		if p == "" || (lid != p && !strings.HasPrefix(lid, p+"-")) {
			continue
		}
		if want == nil || len(p) > len(strings.ToLower(want.MatchPrefix)) {
			want = &defs[i]
		}
	}
	return want
}

// TestLookupProp: against a naive oracle, Lookup returns the definition with the longest matching
// prefix (case-insensitive; an id matches a prefix only exactly or at a "-" boundary), the first
// of equals wins, definitions without a prefix never match, and nothing else matches.
func TestLookupProp(t *testing.T) {
	prefix := rapid.SampledFrom([]string{"", "pick", "pick-zone", "pack", "PICK", "rebin"})
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(0, 6).Draw(t, "n")
		defs := make([]PathDefinition, n)
		for i := range defs {
			defs[i] = PathDefinition{Id: string(rune('A' + i)), MatchPrefix: prefix.Draw(t, "prefix")}
		}
		id := rapid.SampledFrom([]string{"", "pick", "Pick-A", "pick-zone-a", "pick-zonea", "pickle", "pack-1", "rebin-", "x"}).Draw(t, "id")

		want := longestMatch(defs, id)
		got, err := New(defs).Lookup(id)
		if want == nil {
			if !errors.Is(err, ErrUnknownPath) {
				t.Fatalf("Lookup(%q) = %+v, %v; want ErrUnknownPath", id, got, err)
			}
			return
		}
		if err != nil || got.Id != want.Id {
			t.Fatalf("Lookup(%q) = %+v, %v; want %s", id, got, err, want.Id)
		}
	})
}

// TestAdmitsProp: a definition with no intake restriction admits every source; otherwise exactly
// the listed ones.
func TestAdmitsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		intake := rapid.SliceOfN(rapid.SampledFrom([]string{"A", "B", IntakeSlotRelocation}), 0, 3).Draw(t, "intake")
		src := rapid.SampledFrom([]string{"A", "B", "C", "", IntakeSlotRelocation}).Draw(t, "src")
		want := len(intake) == 0
		for _, s := range intake {
			want = want || s == src
		}
		if got := (PathDefinition{Intake: intake}).Admits(src); got != want {
			t.Fatalf("Admits(%q) with intake %v = %v", src, intake, got)
		}
	})
}

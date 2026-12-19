package automation

import (
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"pgregory.net/rapid"
)

func drawCapacity(t *rapid.T) Capacity {
	return Capacity{
		Kind:           rapid.SampledFrom([]Kind{KindAMRFleet, KindASRS, KindStation}).Draw(t, "kind"),
		ID:             rapid.SampledFrom([]string{"a", "b", "c"}).Draw(t, "id"),
		Status:         rapid.SampledFrom([]Status{StatusAvailable, StatusDegraded, StatusUnavailable}).Draw(t, "status"),
		UnitsAvailable: rapid.IntRange(0, 5).Draw(t, "units"),
		OpenWork:       rapid.IntRange(0, 30).Draw(t, "open"),
		BufferLimit:    rapid.IntRange(0, 5).Draw(t, "buffer"),
		QueueDepth:     rapid.IntRange(0, 30).Draw(t, "queue"),
	}
}

// TestVerdictProp: the verdict holds iff some subsystem is unavailable, or (when the factor is
// positive) saturated; the first holding subsystem in input order is the one reported; with the
// factor off, only UNAVAILABLE holds; a held verdict always names a binding and a reason.
func TestVerdictProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		caps := rapid.SliceOfN(rapid.Custom(drawCapacity), 0, 6).Draw(t, "caps")
		factor := rapid.SampledFrom([]float64{0, 0.5, 1, 2, 10}).Draw(t, "factor")
		d := Verdict(caps, Config{OpenWorkFactor: factor})
		want := firstHolder(caps, factor)
		if d.Held != (want >= 0) {
			t.Fatalf("Held=%v, model first-holder=%d for %+v factor %v", d.Held, want, caps, factor)
		}
		if !d.Held {
			if d != (Decision{}) {
				t.Fatalf("a released verdict carries data: %+v", d)
			}
			return
		}
		if d.Binding != caps[want].Binding() || d.Reason == "" {
			t.Fatalf("held verdict %+v, want binding %v", d, caps[want].Binding())
		}
		if (d.Reason == ReasonUnavailable) != (caps[want].Status == StatusUnavailable) {
			t.Fatalf("reason %v for status %v", d.Reason, caps[want].Status)
		}
		if factor == 0 {
			if d2 := Verdict(caps, Config{}); d2.Held && caps[want].Status != StatusUnavailable {
				t.Fatalf("zero factor held for a reason other than UNAVAILABLE: %+v", d2)
			}
		}
	})
}

func firstHolder(caps []Capacity, factor float64) int {
	for i, c := range caps {
		if c.Status == StatusUnavailable || (factor > 0 && saturated(c, factor)) {
			return i
		}
	}
	return -1
}

func saturated(c Capacity, factor float64) bool {
	if c.Kind == KindStation {
		return float64(c.QueueDepth) > factor*float64(max(c.BufferLimit, 1))
	}
	return float64(c.OpenWork) > factor*float64(c.UnitsAvailable)
}

var parserInputs = []string{"AMR_FLEET", "ASRS", "STATION", "AVAILABLE", "DEGRADED", "UNAVAILABLE", "off", "observe", "enforce", "", " ", "OBSERVE", " enforce ", "NaN", "Inf", "-1", "1e3", "0.5", " 2 "}

func drawParserInput(t *rapid.T) string {
	return rapid.OneOf(rapid.SampledFrom(parserInputs), rapid.String()).Draw(t, "s")
}

// TestEnumParsersProp: ParseKind and ParseStatus accept exactly their documented spellings and
// round-trip them.
func TestEnumParsersProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := drawParserInput(t)
		if k, err := ParseKind(s); (err == nil) != (s == "AMR_FLEET" || s == "ASRS" || s == "STATION") || (err == nil && string(k) != s) {
			t.Fatalf("ParseKind(%q) = %q, %v", s, k, err)
		}
		if st, err := ParseStatus(s); (err == nil) != (s == "AVAILABLE" || s == "DEGRADED" || s == "UNAVAILABLE") || (err == nil && string(st) != s) {
			t.Fatalf("ParseStatus(%q) = %q, %v", s, st, err)
		}
	})
}

// TestParseModeProp: blank and "off" are off, "observe"/"enforce" parse case- and
// space-insensitively, anything else is ErrUnknownMode.
func TestParseModeProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := drawParserInput(t)
		m, err := ParseMode(s)
		switch norm := strings.ToLower(strings.TrimSpace(s)); norm {
		case "", "off":
			if err != nil || m != ModeOff {
				t.Fatalf("ParseMode(%q) = %q, %v", s, m, err)
			}
		case "observe", "enforce":
			if err != nil || string(m) != norm {
				t.Fatalf("ParseMode(%q) = %q, %v", s, m, err)
			}
		default:
			if !errors.Is(err, ErrUnknownMode) {
				t.Fatalf("ParseMode(%q) error = %v", s, err)
			}
		}
	})
}

// TestParseFactorAndBindingProp: ParseFactor never returns a negative, NaN or infinite value,
// and accepts every finite non-negative decimal (0 included: the saturation rule off);
// NewBinding accepts exactly a known kind with a non-blank id.
func TestParseFactorAndBindingProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.SampledFrom([]float64{0, 0.5, 1, 2.5, 1e6}).Draw(t, "factor")
		pad := rapid.SampledFrom([]string{"", " "}).Draw(t, "pad")
		if f, err := ParseFactor(pad + strconv.FormatFloat(n, 'f', -1, 64) + pad); err != nil || f != n {
			t.Fatalf("ParseFactor(%v) = %v, %v", n, f, err)
		}
		s := drawParserInput(t)
		f, ferr := ParseFactor(s)
		if ferr != nil {
			if !errors.Is(ferr, ErrInvalidFactor) || f != 0 {
				t.Fatalf("ParseFactor(%q) = %v, %v", s, f, ferr)
			}
		} else if !(f >= 0) || math.IsInf(f, 0) {
			t.Fatalf("ParseFactor(%q) accepted %v", s, f)
		}
		id := rapid.SampledFrom([]string{"", " ", "x"}).Draw(t, "id")
		b, berr := NewBinding(s, id)
		_, kerr := ParseKind(s)
		if (berr == nil) != (kerr == nil && strings.TrimSpace(id) != "") || (berr == nil && b.Key() != s+"/"+id) {
			t.Fatalf("NewBinding(%q, %q) = %+v, %v", s, id, b, berr)
		}
	})
}

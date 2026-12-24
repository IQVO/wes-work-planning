package automation_test

import (
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

func capacityOf(kind automation.Kind, id string, status automation.Status, avail, open int) automation.Capacity {
	return automation.Capacity{Kind: kind, ID: id, Status: status, UnitsTotal: 4, UnitsAvailable: avail, OpenWork: open, MeasuredAt: time.Unix(0, 0).UTC()}
}

func station(status automation.Status, buffer, queue int) automation.Capacity {
	c := capacityOf(automation.KindStation, "ST1", status, 0, 0)
	c.BufferLimit, c.QueueDepth = buffer, queue
	return c
}

func TestVerdict(t *testing.T) {
	asrs := automation.KindASRS
	amr := automation.KindAMRFleet
	tests := []struct {
		name   string
		caps   []automation.Capacity
		factor float64
		held   bool
		reason automation.Reason
		id     string
	}{
		{"no rows is unknown and releases", nil, 2, false, "", ""},
		{"available releases", []automation.Capacity{capacityOf(asrs, "A1", automation.StatusAvailable, 4, 1)}, 0, false, "", ""},
		{"unavailable holds even with factor 0", []automation.Capacity{capacityOf(asrs, "A1", automation.StatusUnavailable, 0, 0)}, 0, true, automation.ReasonUnavailable, "A1"},
		{"degraded does not hold", []automation.Capacity{capacityOf(amr, "R1", automation.StatusDegraded, 1, 1)}, 2, false, "", ""},
		{"saturated holds at open_work above factor*available", []automation.Capacity{capacityOf(asrs, "A1", automation.StatusAvailable, 2, 5)}, 2, true, automation.ReasonSaturated, "A1"},
		{"exactly at the multiple releases", []automation.Capacity{capacityOf(asrs, "A1", automation.StatusAvailable, 2, 4)}, 2, false, "", ""},
		{"factor 0 switches saturation off", []automation.Capacity{capacityOf(asrs, "A1", automation.StatusAvailable, 0, 99)}, 0, false, "", ""},
		{"amr saturation uses the same per-kind rule", []automation.Capacity{capacityOf(amr, "R1", automation.StatusDegraded, 1, 3)}, 2, true, automation.ReasonSaturated, "R1"},
		{"station saturates on queue over buffer, not open_work", []automation.Capacity{station(automation.StatusAvailable, 4, 9)}, 2, true, automation.ReasonSaturated, "ST1"},
		{"station within buffer multiple releases", []automation.Capacity{station(automation.StatusAvailable, 4, 8)}, 2, false, "", ""},
		{"station with zero buffer is treated as one", []automation.Capacity{station(automation.StatusAvailable, 0, 3)}, 2, true, automation.ReasonSaturated, "ST1"},
		{"station ignores units_available and open_work", []automation.Capacity{func() automation.Capacity {
			c := station(automation.StatusAvailable, 4, 0)
			c.OpenWork, c.UnitsAvailable = 100, 0
			return c
		}()}, 2, false, "", ""},
		{"the first held binding is reported", []automation.Capacity{
			capacityOf(asrs, "A1", automation.StatusAvailable, 4, 0),
			capacityOf(amr, "R1", automation.StatusUnavailable, 0, 0),
			capacityOf(asrs, "A2", automation.StatusUnavailable, 0, 0),
		}, 0, true, automation.ReasonUnavailable, "R1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := automation.Verdict(tc.caps, automation.Config{OpenWorkFactor: tc.factor})
			if got.Held != tc.held || got.Reason != tc.reason || got.Binding.ID != tc.id {
				t.Fatalf("Verdict = %+v, want held=%v reason=%q id=%q", got, tc.held, tc.reason, tc.id)
			}
		})
	}
}

func TestParseMode(t *testing.T) {
	for in, want := range map[string]automation.Mode{"": automation.ModeOff, "off": automation.ModeOff, "Observe": automation.ModeObserve, "ENFORCE": automation.ModeEnforce} {
		got, err := automation.ParseMode(in)
		if err != nil || got != want {
			t.Errorf("ParseMode(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	if _, err := automation.ParseMode("on"); err == nil {
		t.Error("ParseMode(on) must fail")
	}
}

func TestParseKindAndStatus(t *testing.T) {
	for _, k := range []string{"AMR_FLEET", "ASRS", "STATION"} {
		if got, err := automation.ParseKind(k); err != nil || string(got) != k {
			t.Errorf("ParseKind(%q) = %v, %v", k, got, err)
		}
	}
	if _, err := automation.ParseKind("CONVEYOR"); err == nil {
		t.Error("unknown kind must fail")
	}
	for _, s := range []string{"AVAILABLE", "DEGRADED", "UNAVAILABLE"} {
		if got, err := automation.ParseStatus(s); err != nil || string(got) != s {
			t.Errorf("ParseStatus(%q) = %v, %v", s, got, err)
		}
	}
	if _, err := automation.ParseStatus("DOWN"); err == nil {
		t.Error("unknown status must fail")
	}
}

func TestNewBinding(t *testing.T) {
	if _, err := automation.NewBinding("ASRS", ""); err == nil {
		t.Error("empty id must fail")
	}
	if _, err := automation.NewBinding("NOPE", "A1"); err == nil {
		t.Error("unknown kind must fail")
	}
	b, err := automation.NewBinding("ASRS", "A1")
	if err != nil || b.Key() != "ASRS/A1" {
		t.Fatalf("NewBinding = %+v, %v", b, err)
	}
}

func TestParseFactor(t *testing.T) {
	if f, err := automation.ParseFactor(""); err != nil || f != 0 {
		t.Errorf("empty factor = %v, %v; want 0", f, err)
	}
	if f, err := automation.ParseFactor("2.5"); err != nil || f != 2.5 {
		t.Errorf("2.5 = %v, %v", f, err)
	}
	for _, bad := range []string{"-1", "x", "NaN", "Inf"} {
		if _, err := automation.ParseFactor(bad); err == nil {
			t.Errorf("ParseFactor(%q) must fail", bad)
		}
	}
}

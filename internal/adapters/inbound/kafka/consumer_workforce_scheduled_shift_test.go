package kafka

import (
	"context"
	"encoding/json"
	"os"
	"runtime"
	"strings"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

const legacyShiftPlanGolden = "testdata/workforce_ShiftPlanCommitted_legacy.golden.json"

func legacyShiftPlanData() shiftPlanCommittedData {
	return shiftPlanCommittedData{
		BuildingId: "wh1", ShiftId: "shift-1", PathId: "pick-zone-a",
		PlannedHeads: 4, PlannedRate: 90, PlannedHours: 8,
	}
}

// A legacy-only message is byte-identical to what it was before the new
// key existed: the key is omitted when absent, never null, never "".
func TestShiftPlanCommittedData_LegacyOnlyIsByteIdentical(t *testing.T) {
	got, err := json.Marshal(legacyShiftPlanData())
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(legacyShiftPlanGolden)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != strings.TrimSpace(string(want)) {
		t.Errorf("legacy-only data changed:\n got %s\nwant %s", got, want)
	}
	if strings.Contains(string(got), scheduledShiftKey) {
		t.Errorf("an absent scheduled_shift_id is on the wire: %s", got)
	}
}

// The key decodes in any JSON shape (null included) and leaves the legacy
// fields as they are. Only its presence is recorded: the consumer never reads it.
func TestShiftPlanCommittedData_DecodesTheKeyInAnyShape(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"string", `"` + scheduledShiftV7 + `"`},
		{"number", `12345`},
		{"object", `{"id":"x"}`},
		{"array", `["x"]`},
		{"boolean", `true`},
		{"null", `null`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := `{"building_id":"wh1","shift_id":"shift-1","path_id":"pick-zone-a",` +
				`"planned_heads":4,"planned_rate":90,"planned_hours":8,"scheduled_shift_id":` + tc.raw + `}`
			var d shiftPlanCommittedData
			if err := json.Unmarshal([]byte(wire), &d); err != nil {
				t.Fatalf("a scheduled_shift_id of this shape stopped the decode: %v", err)
			}
			if !d.ScheduledShiftId.present {
				t.Error("the key was present and not seen")
			}
			if d.ShiftId != "shift-1" || d.PlannedHeads != 4 || d.PathId != "pick-zone-a" {
				t.Errorf("legacy fields decoded as %+v", d)
			}
		})
	}
}

// An absent key is not seen.
func TestShiftPlanCommittedData_AbsentKeyIsNotSeen(t *testing.T) {
	var d shiftPlanCommittedData
	if err := json.Unmarshal([]byte(`{"path_id":"p"}`), &d); err != nil {
		t.Fatal(err)
	}
	if d.ScheduledShiftId.present {
		t.Error("an absent key was seen")
	}
}

// The key costs no copy: a megabyte value allocates what a megabyte unknown
// key allocates (nothing proportional), never a copy of the value.
func TestShiftPlanCommittedData_DoesNotCopyTheKey(t *testing.T) {
	big := []byte(`{"path_id":"p","scheduled_shift_id":"` + strings.Repeat("a", 1<<20) + `"}`)
	var ms1, ms2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms1)
	for range 10 {
		var d shiftPlanCommittedData
		if err := json.Unmarshal(big, &d); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&ms2)
	if per := (ms2.TotalAlloc - ms1.TotalAlloc) / 10; per > 64<<10 {
		t.Errorf("%d bytes allocated per decode of a 1 MB key: the value is copied", per)
	}
}

// Through the real handler: a legacy-only event and the same event naming
// the scheduled shift observe the same labor plan.
func TestHandleWorkforceEvent_ScheduledShiftChangesNothing(t *testing.T) {
	for _, withKey := range []bool{false, true} {
		f := newWorkforceFixture()
		data := map[string]any{
			"building_id": "wh1", "shift_id": "shift-1", "path_id": "pick-zone-a",
			"planned_heads": 4, "planned_rate": 90, "planned_hours": 8,
		}
		if withKey {
			data[scheduledShiftKey] = scheduledShiftV7
		}
		env := testEvent(t, "evt-sched", cloudevents.TypeShiftPlanCommitted, "/warehouse/workforce-management", "pick-zone-a", data)
		if err := f.consumer.handleWorkforceEvent(context.Background(), env); err != nil {
			t.Fatalf("withKey=%v: %v", withKey, err)
		}
		view, err := f.laborPlanViews.FindByPathId(context.Background(), mustPathId(t, "pick-zone-a"))
		if err != nil || view.PlannedHeads != 4 || view.PlannedRate != 90 || view.PlannedHours != 8 {
			t.Errorf("withKey=%v: view %+v err %v", withKey, view, err)
		}
	}
}

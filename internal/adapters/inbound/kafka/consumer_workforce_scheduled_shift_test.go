package kafka

import (
	"context"
	"encoding/json"
	"os"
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

// The key is carried when present, whatever its JSON shape (the consumer
// tolerates it and never reads it), and the legacy fields decode as before.
func TestShiftPlanCommittedData_CarriesTheKeyWhenPresent(t *testing.T) {
	for _, tc := range []struct{ name, raw string }{
		{"string", `"` + scheduledShiftV7 + `"`},
		{"number", `12345`},
		{"object", `{"id":"x"}`},
		{"array", `["x"]`},
		{"boolean", `true`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wire := `{"building_id":"wh1","shift_id":"shift-1","path_id":"pick-zone-a",` +
				`"planned_heads":4,"planned_rate":90,"planned_hours":8,"scheduled_shift_id":` + tc.raw + `}`
			var d shiftPlanCommittedData
			if err := json.Unmarshal([]byte(wire), &d); err != nil {
				t.Fatalf("a scheduled_shift_id of this shape stopped the decode: %v", err)
			}
			if string(d.ScheduledShiftId) != tc.raw {
				t.Errorf("carried %s, want %s", d.ScheduledShiftId, tc.raw)
			}
			if d.ShiftId != "shift-1" || d.PlannedHeads != 4 {
				t.Errorf("legacy fields decoded as %+v", d)
			}
		})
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

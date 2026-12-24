package kafka

// This service's own mirror of the consumed ShiftPlanCommitted
// (apis/asyncapi.yaml) must not contradict itself about scheduled_shift_id.

import (
	"strings"
	"testing"
)

func ownWorkforceSchema(t *testing.T) (*pinnedAsyncAPI, map[string]any) {
	t.Helper()
	doc := loadPinnedAsyncAPI(t, ownAsyncAPIPath)
	schema, _ := doc.Components.Schemas["WorkforceShiftPlanCommittedEvent"].(map[string]any)
	if schema == nil {
		t.Fatal("own asyncapi has no WorkforceShiftPlanCommittedEvent schema")
	}
	return doc, workforceDataSchema(t, schema)
}

// The own mirror documents the optional key: string, minLength 1, never
// required, described with the producer rule and the tolerance, with a
// property-level UUIDv7 example.
func TestScheduledShiftID_OwnContractDocumentsTheOptionalKey(t *testing.T) {
	_, data := ownWorkforceSchema(t)
	assertKeySchema(t, "own schema", data)
	prop := data["properties"].(map[string]any)[scheduledShiftKey].(map[string]any)
	desc, _ := prop["description"].(string)
	for _, want := range []string{"never null", "never empty", "does not read, store or forward", "10000"} {
		if !strings.Contains(strings.Join(strings.Fields(desc), " "), want) {
			t.Errorf("description does not say %q: %q", want, desc)
		}
	}
	if ex, _ := prop["example"].(string); !uuidV7Re.MatchString(ex) {
		t.Errorf("property example %#v is not a UUIDv7 string", prop["example"])
	}
}

// An own example that names the key shows a UUIDv7 string different from
// the legacy shift_id, and is handled.
func TestKill_OwnExampleShowsAUUIDv7String(t *testing.T) {
	doc, _ := ownWorkforceSchema(t)
	n := 0
	for _, ex := range doc.message(t, "WorkforceShiftPlanCommitted").Examples {
		d := ex.Payload["data"].(map[string]any)
		if _, ok := d[scheduledShiftKey]; !ok {
			continue
		}
		n++
		assertKeyExample(t, ex.Name, d)
		if _, _, err := observeGolden(t, freshGoldenID(t, ex.Payload, "own")); err != nil {
			t.Errorf("%s: own example is not handled: %v", ex.Name, err)
		}
	}
	if n == 0 {
		t.Error("no own example carries scheduled_shift_id next to shift_id")
	}
}

// The additive change leaves the legacy required list as it was.
func TestKill_OwnSchemaRequiredListIsTheLegacyOne(t *testing.T) {
	_, data := ownWorkforceSchema(t)
	var got []string
	for _, r := range data["required"].([]any) {
		got = append(got, r.(string))
	}
	want := "building_id,shift_id,path_id,planned_heads,planned_rate,planned_hours"
	if strings.Join(got, ",") != want {
		t.Errorf("required = %v, want %s", got, want)
	}
}

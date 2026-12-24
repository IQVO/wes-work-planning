package kafka

// The optional scheduled_shift_id next to the legacy shift_id on
// workforce-management's ShiftPlanCommitted. This consumer never stores
// or forwards a shift id (the LaborPlanObserved view is keyed by path),
// so the whole obligation is tolerance: the field may be absent, present,
// equal to the legacy value, or any JSON value the envelope accepts, and the outcome is
// always the one the legacy fields alone give.

import (
	"context"
	"regexp"
	"testing"

	ce "github.com/cloudevents/sdk-go/v2/event"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/domain/laborview"
)

const (
	scheduledShiftKey = "scheduled_shift_id"
	ownAsyncAPIPath   = "../../../../apis/asyncapi.yaml"
	scheduledShiftV7  = "0194f3c2-7b1a-7c3e-8a5d-1234567890ab"
)

var uuidV7Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// scheduledShiftShapes are the values a producer (or a bug) may put under
// scheduled_shift_id. None may change what this consumer does.
var scheduledShiftShapes = []struct {
	name  string
	value func(legacy string) any
}{
	{"uuidv7", func(string) any { return scheduledShiftV7 }},
	{"equal to the legacy shift_id", func(legacy string) any { return legacy }},
	{"empty string", func(string) any { return "" }},
	{"null", func(string) any { return nil }},
	{"number", func(string) any { return 12345 }},
	{"boolean", func(string) any { return true }},
	{"object", func(string) any { return map[string]any{"id": scheduledShiftV7} }},
	{"array", func(string) any { return []any{scheduledShiftV7} }},
}

func observeGolden(t *testing.T, payload map[string]any) (ce.Event, laborview.LaborPlanObserved, error) {
	t.Helper()
	evt, err := cloudevents.Decode(goldenJSON(t, payload))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	consumer, views := newWorkforceContractFixture()
	herr := consumer.handleWorkforceEvent(context.Background(), evt)
	if herr != nil {
		return evt, laborview.LaborPlanObserved{}, herr
	}
	path := payload["data"].(map[string]any)["path_id"].(string)
	view, err := views.FindByPathId(context.Background(), mustPathId(t, path))
	if err != nil {
		t.Fatalf("no labor plan observed: %v", err)
	}
	return evt, view, nil
}

// assertKeySchema asserts what a contract that declares scheduled_shift_id
// must say about it: a string, never empty, never required (additive).
func assertKeySchema(t *testing.T, label string, data map[string]any) {
	t.Helper()
	prop, _ := data["properties"].(map[string]any)[scheduledShiftKey].(map[string]any)
	if prop == nil {
		t.Fatalf("%s: data has no %s property", label, scheduledShiftKey)
	}
	if prop["type"] != "string" {
		t.Errorf("%s: type %v, want string", label, prop["type"])
	}
	if n, ok := prop["minLength"]; !ok || goldenInt(t, n) < 1 {
		t.Errorf("%s: minLength %v, want >= 1 (never empty)", label, prop["minLength"])
	}
	required, _ := data["required"].([]any)
	for _, r := range required {
		if r == scheduledShiftKey {
			t.Errorf("%s: %s is required: it must stay optional", label, scheduledShiftKey)
		}
	}
}

// assertKeyExample asserts a wire example that names the key shows what
// the adoption window promises: the legacy shift_id AND a UUIDv7 string
// different from it.
func assertKeyExample(t *testing.T, label string, data map[string]any) {
	t.Helper()
	legacy, ok := data["shift_id"].(string)
	if !ok || legacy == "" {
		t.Errorf("%s: scheduled_shift_id without a non-empty legacy shift_id: the window fills both", label)
	}
	v, _ := data[scheduledShiftKey].(string)
	if !uuidV7Re.MatchString(v) {
		t.Errorf("%s: scheduled_shift_id %#v is not a UUIDv7 string", label, data[scheduledShiftKey])
	}
	if v == legacy {
		t.Errorf("%s: scheduled_shift_id equals shift_id: the example does not show two ids", label)
	}
}

// The producer's pinned contract, WHEN it carries the key (schema or
// example), carries it as a well-formed optional UUIDv7 string next to the
// legacy shift_id. While the producer does not carry it yet this is
// visibly vacuous (see -v), not silently green.
func TestScheduledShiftID_ProducerContractCarriesItWellFormed(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedWorkforceSpec)
	schema, _ := doc.Components.Schemas["ShiftPlanCommittedEvent"].(map[string]any)
	if schema == nil {
		t.Fatal("pinned spec has no ShiftPlanCommittedEvent schema")
	}
	data := workforceDataSchema(t, schema)
	if props, _ := data["properties"].(map[string]any); props[scheduledShiftKey] != nil {
		assertKeySchema(t, "producer schema", data)
	} else {
		t.Logf("VACUOUS: the producer's ShiftPlanCommittedEvent schema does not declare %s yet", scheduledShiftKey)
	}
	carried := 0
	for _, ex := range workforceGoldenExamples(t) {
		d := ex.Payload["data"].(map[string]any)
		if _, ok := d[scheduledShiftKey]; ok {
			carried++
			assertKeyExample(t, "producer example "+ex.Name, d)
		}
	}
	if carried == 0 {
		t.Logf("VACUOUS: no producer ShiftPlanCommitted example carries %s yet", scheduledShiftKey)
	}
}

// Every producer example, with whatever shape the key takes, is handled to
// the view the legacy-only example gives: tolerance, separate from the
// well-formedness the producer promises (the test above).
func TestScheduledShiftID_EveryProducerExampleToleratesAnyShape(t *testing.T) {
	for _, ex := range workforceGoldenExamples(t) {
		t.Run(ex.Name, func(t *testing.T) {
			data := ex.Payload["data"].(map[string]any)
			_, want, err := observeGolden(t, freshGoldenID(t, ex.Payload, "as-published"))
			if err != nil {
				t.Fatalf("the example as published: %v", err)
			}
			legacy, _ := data["shift_id"].(string)
			for _, shape := range scheduledShiftShapes {
				p := freshGoldenID(t, ex.Payload, "shape")
				p["data"].(map[string]any)[scheduledShiftKey] = shape.value(legacy)
				_, got, err := observeGolden(t, p)
				if err != nil {
					t.Fatalf("%s: a scheduled_shift_id the legacy fields do not need stopped the message: %v", shape.name, err)
				}
				if got != want {
					t.Errorf("%s: view %+v, want the legacy-only view %+v", shape.name, got, want)
				}
			}
		})
	}
}

// A message the legacy fields reject is still rejected, with or without
// the new key: the optional field never rescues a bad plan either.
func TestScheduledShiftID_LegacyRejectionsStay(t *testing.T) {
	golden := workforceGoldenExamples(t)[0].Payload
	for _, withNew := range []bool{false, true} {
		p := freshGoldenID(t, golden, "badlegacy")
		data := p["data"].(map[string]any)
		data["planned_heads"] = "six"
		if withNew {
			data[scheduledShiftKey] = scheduledShiftV7
		}
		if _, _, err := observeGolden(t, p); err == nil {
			t.Errorf("with scheduled_shift_id=%v: a non-numeric planned_heads was accepted", withNew)
		}
	}
}

func workforceDataSchema(t *testing.T, schema map[string]any) map[string]any {
	t.Helper()
	for _, item := range allOfItems(schema) {
		m, _ := item.(map[string]any)
		props, _ := m["properties"].(map[string]any)
		if d, ok := props["data"].(map[string]any); ok {
			return d
		}
	}
	t.Fatal("no data schema in the ShiftPlanCommitted event schema")
	return nil
}

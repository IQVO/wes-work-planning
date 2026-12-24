package kafka

// The optional scheduled_shift_id next to the legacy shift_id on
// workforce-management's ShiftPlanCommitted. This consumer never stores
// or forwards a shift id (the LaborPlanObserved view is keyed by path),
// so the whole obligation is tolerance: the field may be absent, present,
// equal to the legacy value, or of any JSON shape, and the outcome is
// always the one the legacy fields alone give.

import (
	"context"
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

// Every producer example that already carries scheduled_shift_id carries
// the legacy shift_id too (the adoption window: both are filled) and is
// handled; every example, with or without it, is handled to the same view
// whatever shape the new key takes.
func TestScheduledShiftID_EveryProducerExampleIsHandled(t *testing.T) {
	for _, ex := range workforceGoldenExamples(t) {
		data := ex.Payload["data"].(map[string]any)
		if _, carries := data[scheduledShiftKey]; carries {
			if _, legacy := data["shift_id"]; !legacy {
				t.Errorf("%s: scheduled_shift_id without the legacy shift_id: the window fills both", ex.Name)
			}
		}
		t.Run(ex.Name, func(t *testing.T) {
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

// The consumed message's mirror in this service's own contract documents
// the optional key: a string property, never required, with a description.
func TestScheduledShiftID_OwnContractDocumentsTheOptionalKey(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, ownAsyncAPIPath)
	var schema map[string]any
	raw, ok := doc.Components.Schemas["WorkforceShiftPlanCommittedEvent"]
	if !ok {
		t.Fatal("own asyncapi has no WorkforceShiftPlanCommittedEvent schema")
	}
	schema, _ = raw.(map[string]any)
	data := workforceDataSchema(t, schema)
	prop, ok := data["properties"].(map[string]any)[scheduledShiftKey].(map[string]any)
	if !ok {
		t.Fatalf("data has no %s property", scheduledShiftKey)
	}
	if prop["type"] != "string" {
		t.Errorf("type %v, want string", prop["type"])
	}
	if d, _ := prop["description"].(string); d == "" {
		t.Error("the optional property carries no description")
	}
	for _, r := range data["required"].([]any) {
		if r == scheduledShiftKey {
			t.Errorf("%s is required: it must stay optional", scheduledShiftKey)
		}
	}
	// the example that names the shift is a real wire document for the
	// consumer, next to the legacy key
	msg := doc.message(t, "WorkforceShiftPlanCommitted")
	var carried int
	for _, ex := range msg.Examples {
		d := ex.Payload["data"].(map[string]any)
		if _, ok := d[scheduledShiftKey]; !ok {
			continue
		}
		carried++
		if _, legacy := d["shift_id"]; !legacy {
			t.Errorf("%s: scheduled_shift_id without shift_id", ex.Name)
		}
		if _, _, err := observeGolden(t, freshGoldenID(t, ex.Payload, "own")); err != nil {
			t.Errorf("%s: own example is not handled: %v", ex.Name, err)
		}
	}
	if carried == 0 {
		t.Error("no own example carries scheduled_shift_id next to shift_id")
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
	t.Fatal("no data schema in WorkforceShiftPlanCommittedEvent")
	return nil
}

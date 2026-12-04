package kafka

// Consumer contract test for the material-flow-control edge (ADR-0052). The
// contract is the PINNED copy of MFC's apis/asyncapi.yaml
// (testdata/material-flow-control.asyncapi.yaml, registered in
// contracts/pinned.json). MFC's asyncapi is 3.0: channels name their topic
// in `address`.
//
// SCOPE: this consumer declares exactly one type. Every loop here iterates
// automationDeclaredTypes, never the producer's catalogue, so MFC adding
// types (it has seven and a sibling plan adds five area types) cannot fail
// this test; only a change to the declared type's own contract can.

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

const (
	pinnedMFCSpec          = "testdata/material-flow-control.asyncapi.yaml"
	subsystemCapacityMsg   = "SubsystemCapacityChanged"
	subsystemCapacitySchem = "SubsystemCapacityChangedEvent"
	subsystemCapacityURN   = "urn:warehouse:material-flow-control:events:SubsystemCapacityChanged:v1"
)

// automationDeclaredTypes is every MFC type this consumer reads.
var automationDeclaredTypes = []string{cloudevents.TypeSubsystemCapacityChanged}

type mfcChannels struct {
	Channels map[string]struct {
		Address  string         `yaml:"address"`
		Messages map[string]any `yaml:"messages"`
	} `yaml:"channels"`
}

// A1: the integration topic the consumer reads is documented by the pinned
// spec and lists the declared message.
func TestPinnedAsyncAPICoversSubscriptions_MaterialFlowControl(t *testing.T) {
	raw, err := os.ReadFile(pinnedMFCSpec)
	if err != nil {
		t.Fatalf("read pinned spec (copy it from the producer): %v", err)
	}
	var doc mfcChannels
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse pinned spec: %v", err)
	}
	for _, ch := range doc.Channels {
		if ch.Address != cloudevents.TopicMaterialFlowControlEvents {
			continue
		}
		if _, ok := ch.Messages[subsystemCapacityMsg]; !ok {
			t.Fatalf("channel %s does not list %s", ch.Address, subsystemCapacityMsg)
		}
		return
	}
	t.Fatalf("pinned spec has no channel with address %q", cloudevents.TopicMaterialFlowControlEvents)
}

// A2: every declared type is the type string and dataschema the producer's
// own examples carry, and each example decodes through the REAL decode path.
func TestGoldenEventsDecode_SubsystemCapacityChanged(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedMFCSpec)
	msg := doc.message(t, subsystemCapacityMsg)
	if len(msg.Examples) == 0 {
		t.Fatal("pinned spec documents SubsystemCapacityChanged without examples")
	}
	for _, ex := range msg.Examples {
		evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
		if err != nil {
			t.Fatalf("decode golden example: %v", err)
		}
		if !contains(automationDeclaredTypes, evt.Type()) {
			t.Errorf("golden example type %q is not a declared type %v", evt.Type(), automationDeclaredTypes)
		}
		if evt.DataSchema() != subsystemCapacityURN {
			t.Errorf("dataschema %q, want %q", evt.DataSchema(), subsystemCapacityURN)
		}
		var data subsystemCapacityChangedData
		if err := evt.DataAs(&data); err != nil {
			t.Fatalf("decode data: %v", err)
		}
		c, err := data.toCapacity()
		if err != nil {
			t.Fatalf("golden example is not a valid capacity: %v", err)
		}
		if c.Binding().Key() != evt.Subject() {
			t.Errorf("subject %q must equal <subsystem_kind>/<subsystem_id> %q", evt.Subject(), c.Binding().Key())
		}
	}
}

// A3: the pinned schema's `required` list contains every field the decoder
// reads, with the type the decoder expects, and its enums are exactly what
// the domain parses.
func TestPinnedSchemaMatchesDecoder_SubsystemCapacityChanged(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedMFCSpec)
	data := capacityDataSchema(t, doc)
	required := map[string]bool{}
	for _, r := range requiredList(data) {
		required[r] = true
	}
	props, _ := data["properties"].(map[string]any)
	rt := reflect.TypeOf(subsystemCapacityChangedData{})
	for i := 0; i < rt.NumField(); i++ {
		f := rt.Field(i)
		name := strings.Split(f.Tag.Get("json"), ",")[0]
		if !required[name] {
			t.Errorf("decoder reads %q but the pinned schema does not require it", name)
		}
		p, ok := props[name].(map[string]any)
		if !ok {
			t.Errorf("pinned schema has no property %q", name)
			continue
		}
		if want := jsonSchemaType(f.Type); p["type"] != want {
			t.Errorf("property %q is %v in the pinned schema, decoder expects %s", name, p["type"], want)
		}
	}
	assertEnum(t, props, "subsystem_kind", func(s string) error { _, err := automation.ParseKind(s); return err })
	assertEnum(t, props, "status", func(s string) error { _, err := automation.ParseStatus(s); return err })
}

func capacityDataSchema(t *testing.T, doc *pinnedAsyncAPI) map[string]any {
	t.Helper()
	schema, _ := doc.Components.Schemas[subsystemCapacitySchem].(map[string]any)
	items, _ := schema["allOf"].([]any)
	for _, it := range items {
		m, _ := it.(map[string]any)
		props, _ := m["properties"].(map[string]any)
		if data, ok := props["data"].(map[string]any); ok {
			return data
		}
	}
	t.Fatalf("pinned schema %s declares no data object", subsystemCapacitySchem)
	return nil
}

func jsonSchemaType(rt reflect.Type) string {
	switch rt.Kind() {
	case reflect.Int, reflect.Int32, reflect.Int64:
		return "integer"
	default:
		return "string" // strings and the date-time fields
	}
}

// assertEnum asserts the spec enum of prop is non-empty and that every value
// parses in the domain (a producer enum value the consumer rejects would
// dead-letter a real fact).
func assertEnum(t *testing.T, props map[string]any, prop string, parse func(string) error) {
	t.Helper()
	p, _ := props[prop].(map[string]any)
	values, _ := p["enum"].([]any)
	if len(values) == 0 {
		t.Errorf("pinned schema property %q declares no enum", prop)
	}
	for _, v := range values {
		if s, _ := v.(string); parse(s) != nil {
			t.Errorf("pinned enum value %q of %q is not parsed by the domain", s, prop)
		}
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

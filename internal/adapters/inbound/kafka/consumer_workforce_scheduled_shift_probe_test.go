package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

func probeEnvelope(dataInner string) []byte {
	return []byte(`{"specversion":"1.0","id":"probe-1","source":"/warehouse/workforce-management","type":"` +
		cloudevents.TypeShiftPlanCommitted + `","subject":"pick-zone-a","time":"2026-10-06T09:00:00Z","datacontenttype":"application/json","data":{` + dataInner + `}}`)
}

const probeGoodLegacy = `"building_id":"b","shift_id":"s","path_id":"pick-zone-a","planned_heads":4,"planned_rate":90,"planned_hours":8`

var probeLegacyVariants = map[string]string{
	"good":              probeGoodLegacy,
	"heads-string":      `"building_id":"b","shift_id":"s","path_id":"pick-zone-a","planned_heads":"six","planned_rate":90,"planned_hours":8`,
	"heads-float":       `"building_id":"b","shift_id":"s","path_id":"pick-zone-a","planned_heads":4.5,"planned_rate":90,"planned_hours":8`,
	"unknown-path":      `"building_id":"b","shift_id":"s","path_id":"zzz-nope","planned_heads":4,"planned_rate":90,"planned_hours":8`,
	"missing-path":      `"building_id":"b","shift_id":"s","planned_heads":4,"planned_rate":90,"planned_hours":8`,
	"rate-string":       `"building_id":"b","shift_id":"s","path_id":"pick-zone-a","planned_heads":4,"planned_rate":"x","planned_hours":8`,
	"shift-id-number":   `"building_id":"b","shift_id":7,"path_id":"pick-zone-a","planned_heads":4,"planned_rate":90,"planned_hours":8`,
	"data-empty-object": ``,
}

func probeShapes() map[string]string {
	deep := func(n int) string { return strings.Repeat("[", n) + strings.Repeat("]", n) }
	deepObj := func(n int) string { return strings.Repeat(`{"a":`, n) + `1` + strings.Repeat("}", n) }
	return map[string]string{
		"null":            `null`,
		"empty-string":    `""`,
		"string":          `"0194f3c2-7b1a-7c3e-8a5d-1234567890ab"`,
		"padded-string":   `"  0194f3c2-7b1a-7c3e-8a5d-1234567890ab \n"`,
		"int":             `12345`,
		"float":           `1.5e3`,
		"huge-number":     `1e999`,
		"neg-zero":        `-0`,
		"uuidv4":          `"3f2b8c1e-9d4a-4b7e-8a5d-1234567890ab"`,
		"crlf-string":     `"a\r\nforged log line"`,
		"object":          `{"id":"x"}`,
		"empty-object":    `{}`,
		"array":           `["x"]`,
		"empty-array":     `[]`,
		"true":            `true`,
		"false":           `false`,
		"lone-surrogate":  `"\ud800"`,
		"nul-escape":      `"\u0000"`,
		"nested-100":      deep(100),
		"nested-9000":     deep(9000),
		"nested-obj-4000": deepObj(4000),
		"string-1MB":      `"` + strings.Repeat("a", 1<<20) + `"`,
		"array-100k-ints": "[" + strings.Repeat("1,", 100000) + "1]",
	}
}

type probeOutcome struct {
	err  bool
	cls  string
	view string
}

func firstLine(s string) string {
	if len(s) > 200 {
		s = s[:200]
	}
	return strings.SplitN(s, "\n", 2)[0]
}

func probeRun(t *testing.T, legacy, keyFrag string) probeOutcome {
	t.Helper()
	inner := legacy
	if keyFrag != "" {
		if inner != "" {
			inner += ","
		}
		inner += keyFrag
	}
	evt, err := cloudevents.Decode(probeEnvelope(inner))
	if err != nil {
		return probeOutcome{err: true, cls: "envelope:" + firstLine(err.Error())}
	}
	f := newWorkforceFixture()
	herr := f.consumer.handleWorkforceEvent(context.Background(), evt)
	if herr != nil {
		s := herr.Error()
		if i := strings.Index(s, "failed to unmarshal: "); i >= 0 {
			s = s[i+len("failed to unmarshal: "):]
		}
		return probeOutcome{err: true, cls: firstLine(s)}
	}
	v, err := f.laborPlanViews.FindByPathId(context.Background(), mustPathId(t, "pick-zone-a"))
	if err != nil {
		return probeOutcome{cls: "noview"}
	}
	return probeOutcome{view: fmt.Sprintf("%+v", v)}
}

func probeInner(legacy, shape, pos string) string {
	join := func(parts ...string) string {
		var out []string
		for _, p := range parts {
			if p != "" {
				out = append(out, p)
			}
		}
		return strings.Join(out, ",")
	}
	switch pos {
	case "last":
		return join(legacy, `"scheduled_shift_id":`+shape)
	case "first":
		return join(`"scheduled_shift_id":`+shape, legacy)
	case "dupe-bad-then-good":
		return join(`"scheduled_shift_id":{"x":[1]}`, legacy, `"scheduled_shift_id":`+shape)
	case "dupe-good-then-bad":
		return join(`"scheduled_shift_id":`+shape, legacy, `"scheduled_shift_id":true`)
	}
	return join(legacy, `"SCHEDULED_SHIFT_ID":`+shape)
}

// heavyShapes are the megabyte-scale and deeply nested values: they run in one
// position and for two legacy variants only, to keep the suite fast.
var heavyShapes = map[string]bool{"nested-9000": true, "nested-obj-4000": true, "string-1MB": true, "array-100k-ints": true}

// For every legacy variant, shape and position of the key, the outcome equals the legacy-only outcome.
func TestProbe_ShapesNeverChangeOutcome(t *testing.T) {
	positions := []string{"last", "first", "dupe-bad-then-good", "dupe-good-then-bad", "upper-case-key"}
	for lname, legacy := range probeLegacyVariants {
		want := probeRun(t, legacy, "")
		for sname, shape := range probeShapes() {
			for _, pos := range positions {
				if heavyShapes[sname] && (pos != "last" || (lname != "good" && lname != "heads-string")) {
					continue
				}
				got := probeRun(t, "", probeInner(legacy, shape, pos))
				if got != want {
					t.Errorf("legacy=%s shape=%s pos=%s: outcome %+v, want legacy-only %+v", lname, sname, pos, got, want)
				}
			}
		}
	}
}

// Dispatch level: a key never moves a message between handled and dead-lettered.
func TestProbe_DispatchDLQClass(t *testing.T) {
	const topic = cloudevents.TopicWorkforceEvents
	for _, lname := range []string{"good", "heads-string"} {
		var want int
		for i, key := range []string{"", `"scheduled_shift_id":{"id":1}`, `"scheduled_shift_id":null`} {
			dlq := &fakeDLQ{}
			f := newWorkforceFixture()
			f.consumer.dlqWriters = map[string]dlqWriter{topic: dlq}
			f.consumer.logger = slog.New(slog.DiscardHandler)
			inner := probeLegacyVariants[lname]
			if key != "" {
				inner += "," + key
			}
			ctx := context.Background()
			err := f.consumer.dispatch(ctx, ctx, trace.SpanFromContext(ctx), topic, kafkago.Message{Value: probeEnvelope(inner)}, f.consumer.handleWorkforceEvent)
			if err != nil {
				t.Fatalf("dispatch: %v", err)
			}
			if i == 0 {
				want = dlq.count()
			} else if dlq.count() != want {
				t.Errorf("%s key=%s: dlq=%d want %d", lname, key, dlq.count(), want)
			}
		}
	}
}

// The failure path may log the data text (CR/LF stripped, as for any unknown key),
// but a key that carries CR/LF never forges a log line.
func TestProbe_FailurePathLogHasNoForgedLine(t *testing.T) {
	var buf bytes.Buffer
	dlq := &fakeDLQ{}
	f := newWorkforceFixture()
	f.consumer.dlqWriters = map[string]dlqWriter{cloudevents.TopicWorkforceEvents: dlq}
	f.consumer.logger = slog.New(slog.NewTextHandler(&buf, nil))
	ctx := context.Background()
	inner := probeLegacyVariants["heads-string"] + `,"scheduled_shift_id":"a\r\nFORGED-LINE level=ERROR"`
	_ = f.consumer.dispatch(ctx, ctx, trace.SpanFromContext(ctx), cloudevents.TopicWorkforceEvents, kafkago.Message{Value: probeEnvelope(inner)}, f.consumer.handleWorkforceEvent)
	if dlq.count() != 1 {
		t.Fatalf("a legacy-bad message was not dead-lettered once: %d", dlq.count())
	}
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.HasPrefix(line, "FORGED-LINE") {
			t.Errorf("the key forged a log line: %q", line)
		}
	}
}

// Depth beyond encoding/json's 10000 limit: the bound of "any shape" is the
// envelope's, exactly as for an unknown key (no regression).
func TestProbe_DepthBeyondJSONLimit(t *testing.T) {
	deep := strings.Repeat("[", 10001) + strings.Repeat("]", 10001)
	withKey := probeRun(t, probeGoodLegacy, `"scheduled_shift_id":`+deep)
	unknown := probeRun(t, probeGoodLegacy, `"zzz_unknown":`+deep)
	if withKey != unknown {
		t.Errorf("the key beyond the depth limit gives %+v, an unknown key gives %+v", withKey, unknown)
	}
	if !withKey.err {
		t.Errorf("a 10001-deep value was accepted: the documented bound moved")
	}
}

func FuzzProbeScheduledShiftDifferential(f *testing.F) {
	for _, s := range []string{`null`, `""`, `"x"`, `1`, `{}`, `[]`, `true`, `{"a":[1,{"b":null}]}`, `"\ud800"`, `1e999`} {
		f.Add([]byte(s), uint8(0))
	}
	f.Fuzz(func(t *testing.T, raw []byte, which uint8) {
		if !json.Valid(raw) {
			t.Skip()
		}
		names := []string{"good", "heads-string", "unknown-path", "heads-float"}
		legacy := probeLegacyVariants[names[int(which)%len(names)]]
		want := probeRun(t, legacy, "")
		got := probeRun(t, "", legacy+`,"scheduled_shift_id":`+string(raw))
		if got != want {
			t.Fatalf("key=%q: outcome %+v, want %+v", raw, got, want)
		}
	})
}

package kafka

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

// Kills handler_log_the_key: the handler never logs the key.
func TestKill_HandlerNeverLogsTheKey(t *testing.T) {
	var buf bytes.Buffer
	f := newWorkforceFixture()
	f.consumer.logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	evt, err := cloudevents.Decode(probeEnvelope(probeGoodLegacy + `,"scheduled_shift_id":"MARKER-abc"`))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.consumer.handleWorkforceEvent(context.Background(), evt); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "MARKER-abc") {
		t.Errorf("the key reached the log: %s", buf.String())
	}
}

// Kills handler_key_into_event_id: the dedupe key stays the CloudEvents id, whatever the key says.
func TestKill_DedupeIsByCloudEventsIDNotByKey(t *testing.T) {
	f := newWorkforceFixture()
	first, _ := cloudevents.Decode(probeEnvelope(probeGoodLegacy + `,"scheduled_shift_id":"A"`))
	second, _ := cloudevents.Decode(probeEnvelope(strings.Replace(probeGoodLegacy, `"planned_heads":4`, `"planned_heads":9`, 1) + `,"scheduled_shift_id":"B"`))
	if err := f.consumer.handleWorkforceEvent(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if err := f.consumer.handleWorkforceEvent(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	v, err := f.laborPlanViews.FindByPathId(context.Background(), mustPathId(t, "pick-zone-a"))
	if err != nil || v.PlannedHeads != 4 {
		t.Errorf("a redelivery (same CloudEvents id) with another key changed the view: %+v %v", v, err)
	}
}

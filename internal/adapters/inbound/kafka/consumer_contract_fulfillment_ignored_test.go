package kafka

// The pinned fulfillment-execution spec also documents a channel this
// context does not read: fulfillment-execution consumes
// equipment-management's events on warehouse.equipment-management.events
// into its own equipment copy and says so in its AsyncAPI. This context
// subscribes to none of that topic, so those three messages are
// DELIBERATELY IGNORED here. The test below keeps that a decision rather
// than an accident: a fourth or renamed message on the channel fails it
// and forces someone to rule on the new message, and every example the
// producer documents is run through the real decode and the real
// fulfillment handler to show it changes nothing in this service.
//
// The same holds for TaskLeaseReleased, which the producer publishes on
// warehouse.fulfillment.events itself (the topic this context reads) when a
// leased task goes back to the pool because its equipment left the station.
// This context acts only on TaskCompleted, so that message is deliberately
// ignored by handleFulfillmentEvent; the second test below pins that.

import (
	"context"
	"sort"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

const pinnedFulfillmentEquipmentTopic = "warehouse.equipment-management.events"

// deliberatelyIgnoredEquipmentMessages are the pinned spec's message names
// on the equipment-management channel, each with the CloudEvents type it
// carries. None is consumed by this context.
var deliberatelyIgnoredEquipmentMessages = map[string]string{
	"EquipmentSignedOn":            "com.warehouse.wms.equipment-management.session.EquipmentSignedOn",
	"EquipmentSignedOff":           "com.warehouse.wms.equipment-management.session.EquipmentSignedOff",
	"EquipmentAvailabilityChanged": "com.warehouse.wms.equipment-management.equipmentunit.EquipmentAvailabilityChanged",
}

func TestPinnedFulfillmentSpec_EquipmentManagementChannelIsDeliberatelyIgnored(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedFulfillmentSpec)

	names, _ := doc.channelMessageNames(t, pinnedFulfillmentEquipmentTopic)
	sort.Strings(names)
	want := make([]string, 0, len(deliberatelyIgnoredEquipmentMessages))
	for name := range deliberatelyIgnoredEquipmentMessages {
		want = append(want, name)
	}
	sort.Strings(want)
	if len(names) != len(want) {
		t.Fatalf("the pinned spec documents %v on %s, this test names %v as deliberately ignored: rule on the difference",
			names, pinnedFulfillmentEquipmentTopic, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("the pinned spec documents %v on %s, this test names %v as deliberately ignored: rule on the difference",
				names, pinnedFulfillmentEquipmentTopic, want)
		}
	}

	c := newConsumer([]string{"localhost:1"}, "g", cloudevents.TopicFulfillmentEvents, nil, nil, nil, nil, nil, testCatalogue(), nil)
	for _, s := range c.readers() {
		if s.reader.Config().Topic == pinnedFulfillmentEquipmentTopic {
			t.Errorf("this consumer subscribes to %s: it is deliberately ignored, not consumed", pinnedFulfillmentEquipmentTopic)
		}
	}
	_ = c.Close()

	for name, wantType := range deliberatelyIgnoredEquipmentMessages {
		msg := doc.message(t, name)
		if len(msg.Examples) == 0 {
			t.Fatalf("pinned spec documents %s without an example", name)
		}
		for _, ex := range msg.Examples {
			t.Run(name+"/"+ex.Name, func(t *testing.T) {
				runIgnoredEquipmentExample(t, ex, wantType)
			})
		}
	}
}

// runIgnoredEquipmentExample decodes one producer example and hands it to
// the fulfillment handler: a nil error, and a released work unit that is
// still released afterwards.
func runIgnoredEquipmentExample(t *testing.T, ex pinnedExample, wantType string) {
	t.Helper()
	evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
	if err != nil {
		t.Fatalf("decode the producer's example: %v", err)
	}
	if evt.Type() != wantType {
		t.Fatalf("example type %q, want %q", evt.Type(), wantType)
	}
	const unitId = "wu-equipment-ignored"
	consumer, workUnits := newFulfillmentContractFixture(t, unitId)
	if err := consumer.handleFulfillmentEvent(context.Background(), evt); err != nil {
		t.Fatalf("a deliberately ignored event must be skipped, not an error: %v", err)
	}
	unit, err := workUnits.FindById(context.Background(), unitId)
	if err != nil {
		t.Fatalf("work unit lookup: %v", err)
	}
	if unit.State() == workunit.Completed {
		t.Errorf("a deliberately ignored event completed a work unit")
	}
}

const (
	pinnedFulfillmentLeaseReleasedMessage = "TaskLeaseReleased"
	pinnedFulfillmentLeaseReleasedType    = "com.warehouse.wes.fulfillment-execution.task.TaskLeaseReleased"
)

// TaskLeaseReleased sits on the channel this context reads and is not ours:
// the pinned spec documents it there, the producer's own example decodes
// through the real cloudevents.Decode, and the real handler skips it with a
// nil error and completes nothing.
func TestPinnedFulfillmentSpec_TaskLeaseReleasedIsDeliberatelyIgnored(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedFulfillmentSpec)

	documented := doc.documentedTypes(t, cloudevents.TopicFulfillmentEvents)
	if !documented[pinnedFulfillmentLeaseReleasedType] {
		t.Fatalf("pinned spec no longer documents %s on %s (documented: %v): rule on the change",
			pinnedFulfillmentLeaseReleasedType, cloudevents.TopicFulfillmentEvents, documented)
	}
	if cloudevents.TypeTaskCompleted == pinnedFulfillmentLeaseReleasedType {
		t.Fatalf("TaskCompleted and TaskLeaseReleased share a type")
	}

	msg := doc.message(t, pinnedFulfillmentLeaseReleasedMessage)
	if len(msg.Examples) == 0 {
		t.Fatalf("pinned spec documents %s without an example", pinnedFulfillmentLeaseReleasedMessage)
	}
	for _, ex := range msg.Examples {
		t.Run(ex.Name, func(t *testing.T) {
			runIgnoredEquipmentExample(t, ex, pinnedFulfillmentLeaseReleasedType)
		})
	}
}

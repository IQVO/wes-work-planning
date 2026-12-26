package kafka

// The pinned pick-face-replenishment spec documents a message on the topic
// this context reads that it does not act on: ReplenishmentPriorityRaised
// (an open request raised to URGENT; the producer publishes it only with its
// escalation switch on). This context plans REPLENISH work from
// ReplenishmentRequested and withdraws it on ReplenishmentCancelled; the
// priority raise is DELIBERATELY IGNORED, as ReplenishmentCompleted already
// is. The tests below keep that a decision rather than an accident: a fifth
// or renamed message on the channel fails the first one and forces someone to
// rule on it, and the producer's own example is run through the real decoder
// and the real handler to show it changes nothing in this service.

import (
	"context"
	"sort"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

const (
	pinnedPickFacePriorityRaisedMessage = "ReplenishmentPriorityRaised"
	pinnedPickFacePriorityRaisedType    = "com.warehouse.wms.pick-face-replenishment.replenishment.ReplenishmentPriorityRaised"
)

// pickFaceIntegrationMessages is every message the pinned spec documents on
// the integration topic, split by what this context does with it.
var (
	pickFaceConsumedMessages = []string{"ReplenishmentRequested", "ReplenishmentCancelled"}
	pickFaceIgnoredMessages  = []string{"ReplenishmentCompleted", pinnedPickFacePriorityRaisedMessage}
)

func TestPinnedPickFaceSpec_IntegrationChannelMessagesAreAllRuledOn(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedPickFaceSpec)

	names, _ := doc.channelMessageNames(t, cloudevents.TopicPickFaceReplenishmentEvents)
	sort.Strings(names)
	want := append(append([]string{}, pickFaceConsumedMessages...), pickFaceIgnoredMessages...)
	sort.Strings(want)
	if len(names) != len(want) {
		t.Fatalf("the pinned spec documents %v on %s, this test rules on %v: rule on the difference",
			names, cloudevents.TopicPickFaceReplenishmentEvents, want)
	}
	for i := range want {
		if names[i] != want[i] {
			t.Fatalf("the pinned spec documents %v on %s, this test rules on %v: rule on the difference",
				names, cloudevents.TopicPickFaceReplenishmentEvents, want)
		}
	}

	documented := doc.documentedTypes(t, cloudevents.TopicPickFaceReplenishmentEvents)
	if !documented[pinnedPickFacePriorityRaisedType] {
		t.Fatalf("pinned spec no longer documents %s on %s (documented: %v): rule on the change",
			pinnedPickFacePriorityRaisedType, cloudevents.TopicPickFaceReplenishmentEvents, documented)
	}
	if pinnedPickFacePriorityRaisedType == cloudevents.TypeReplenishmentRequested ||
		pinnedPickFacePriorityRaisedType == cloudevents.TypeReplenishmentCancelled {
		t.Fatalf("ReplenishmentPriorityRaised shares a type with a consumed message")
	}
}

// ReplenishmentPriorityRaised is not ours: the producer's own example goes
// through the real handle path with a nil error and plans or changes
// nothing, whether the request was planned before (the raise follows its
// ReplenishmentRequested on the same partition) or was never seen.
func TestPinnedPickFaceSpec_PriorityRaisedIsDeliberatelyIgnored(t *testing.T) {
	requested := pickFaceGoldenExamples(t, "ReplenishmentRequested")[0].Payload
	for _, ex := range pickFaceGoldenExamples(t, pinnedPickFacePriorityRaisedMessage) {
		t.Run(ex.Name, func(t *testing.T) {
			evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
			if err != nil {
				t.Fatalf("decode the producer's example: %v", err)
			}
			if evt.Type() != pinnedPickFacePriorityRaisedType {
				t.Fatalf("example type %q, want %q", evt.Type(), pinnedPickFacePriorityRaisedType)
			}
			unitId := workunit.ReplenishmentWorkUnitId(ex.Payload["data"].(map[string]any)["request_id"].(string))
			t.Run("never seen", func(t *testing.T) { runPriorityRaisedNeverSeen(t, ex, unitId) })
			t.Run("after its request", func(t *testing.T) { runPriorityRaisedAfterRequest(t, ex, requested, unitId) })
		})
	}
}

// runPriorityRaisedNeverSeen hands the raise to a consumer that never saw
// its request: a nil error and no unit planned.
func runPriorityRaisedNeverSeen(t *testing.T, ex pinnedExample, unitId string) {
	t.Helper()
	consumer, workUnits := newReplenishmentContractConsumer()
	if err := consumer.handle(context.Background(), replenishmentMsg(goldenJSON(t, ex.Payload))); err != nil {
		t.Fatalf("a deliberately ignored event must be skipped, not an error: %v", err)
	}
	if _, err := workUnits.FindById(context.Background(), unitId); err == nil {
		t.Errorf("a priority raise planned a REPLENISH unit %s", unitId)
	}
}

// runPriorityRaisedAfterRequest plans the request, then hands the raise to
// the same consumer: a nil error and the unit's state and CPT unchanged.
func runPriorityRaisedAfterRequest(t *testing.T, ex pinnedExample, requested map[string]any, unitId string) {
	t.Helper()
	consumer, workUnits := newReplenishmentContractConsumer()
	if err := consumer.handle(context.Background(), replenishmentMsg(goldenJSON(t, requested))); err != nil {
		t.Fatalf("requested handle: %v", err)
	}
	before, err := workUnits.FindById(context.Background(), unitId)
	if err != nil {
		t.Fatalf("the request planned no unit %s: %v", unitId, err)
	}
	wasState, wasCpt := before.State(), before.CPT()
	if err := consumer.handle(context.Background(), replenishmentMsg(goldenJSON(t, ex.Payload))); err != nil {
		t.Fatalf("a deliberately ignored event must be skipped, not an error: %v", err)
	}
	after, err := workUnits.FindById(context.Background(), unitId)
	if err != nil {
		t.Fatalf("a priority raise withdrew the unit %s: %v", unitId, err)
	}
	if after.State() != wasState || !after.CPT().Equals(wasCpt) {
		t.Errorf("a priority raise changed the unit: state %v -> %v, cpt %v -> %v",
			wasState, after.State(), wasCpt, after.CPT())
	}
}

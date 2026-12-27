package kafka

// PickShortReported (ADR-0062), checked against the producer's own pinned
// examples.

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

func TestGoldenEventsDecode_FulfillmentPickShortReported(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedFulfillmentSpec)
	if !doc.documentedTypes(t, cloudevents.TopicFulfillmentEvents)[cloudevents.TypePickShortReported] {
		t.Fatalf("pinned spec does not document %s", cloudevents.TypePickShortReported)
	}
	msg := doc.message(t, "PickShortReported")
	if len(msg.Examples) == 0 {
		t.Fatal("pinned spec documents PickShortReported without examples")
	}
	for _, ex := range msg.Examples {
		t.Run(ex.Name, func(t *testing.T) { runPickShortGolden(t, ex) })
	}
}

// runPickShortGolden releases a unit for the example's order line (a fixed one
// when the example names none) and feeds the example to the real handler.
func runPickShortGolden(t *testing.T, ex pinnedExample) {
	t.Helper()
	ctx := context.Background()
	evt, err := cloudevents.Decode(goldenJSON(t, ex.Payload))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var data pickShortReportedData
	if err := cloudevents.DataAs(evt, &data); err != nil {
		t.Fatalf("data: %v", err)
	}
	ref, lineNo, want := data.OrderRef, data.LineNo, workunit.Shorted
	if ref == "" || lineNo == 0 {
		ref, lineNo, want = "order-x", 1, workunit.Released
	}
	consumer, workUnits := newPickShortFixture(t, ref, lineNo)
	for range 2 { // the second delivery changes nothing
		if err := consumer.handleFulfillmentEvent(ctx, evt); err != nil {
			t.Fatalf("handle: %v", err)
		}
		unit, err := workUnits.FindById(ctx, "wu-short")
		if err != nil || unit.State() != want {
			t.Fatalf("unit %v, %v; want %v", unit, err, want)
		}
	}
}

func newPickShortFixture(t *testing.T, ref string, lineNo int) (*Consumer, *memory.WorkUnitRepo) {
	t.Helper()
	ctx := context.Background()
	workUnits, pools := memory.NewWorkUnitRepo(), memory.NewWorkPoolRepo()
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)}
	path, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := usecases.NewEnqueueWorkUnit(workUnits, pools, publisher, clock).Execute(ctx, usecases.EnqueueWorkUnitRequest{
		WorkUnitId: "wu-short", PathId: path, CPT: shared.NewCPT(clock.At.Add(time.Hour)), Reference: ref, LineNo: lineNo,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := usecases.NewReleaseNextWork(pools, workUnits, publisher, clock).Execute(ctx, usecases.ReleaseNextWorkRequest{PathId: path}); err != nil {
		t.Fatal(err)
	}
	record := usecases.NewRecordCompletion(workUnits, pools, publisher, clock)
	c := (&Consumer{catalogue: testCatalogue()}).WithPickShort(
		usecases.NewApplyPickShortReported(workUnits, record, memory.NewProcessedEventRepo()))
	return c, workUnits
}

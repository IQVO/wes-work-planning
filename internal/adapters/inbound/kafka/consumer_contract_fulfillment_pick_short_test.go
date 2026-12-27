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

// Two released units share the order line, so only work_unit_id can pick one.
func TestHandlePickShortReported_UsesWorkUnitId(t *testing.T) {
	ctx := context.Background()
	doc := loadPinnedAsyncAPI(t, pinnedFulfillmentSpec)
	payload := doc.message(t, "PickShortReported").Examples[0].Payload
	evt, err := cloudevents.Decode(goldenJSON(t, payload))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	var data pickShortReportedData
	if err := cloudevents.DataAs(evt, &data); err != nil {
		t.Fatalf("data: %v", err)
	}
	if data.WorkUnitId == "" {
		t.Fatal("pinned example names no work_unit_id")
	}
	consumer, workUnits := newPickShortFixture(t, data.OrderRef, data.LineNo, "wu-other", data.WorkUnitId)
	if err := consumer.handleFulfillmentEvent(ctx, evt); err != nil {
		t.Fatalf("handle: %v", err)
	}
	for id, want := range map[string]workunit.State{data.WorkUnitId: workunit.Shorted, "wu-other": workunit.Released} {
		u, err := workUnits.FindById(ctx, id)
		if err != nil || u.State() != want {
			t.Fatalf("unit %s: %v, %v; want %v", id, u, err, want)
		}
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
	id, ref, lineNo, want := data.WorkUnitId, data.OrderRef, data.LineNo, workunit.Shorted
	if id == "" && (ref == "" || lineNo == 0) {
		want = workunit.Released
	}
	if id == "" {
		id = "wu-short"
	}
	if ref == "" || lineNo == 0 {
		ref, lineNo = "order-x", 1
	}
	consumer, workUnits := newPickShortFixture(t, ref, lineNo, id)
	for range 2 { // the second delivery changes nothing
		if err := consumer.handleFulfillmentEvent(ctx, evt); err != nil {
			t.Fatalf("handle: %v", err)
		}
		unit, err := workUnits.FindById(ctx, id)
		if err != nil || unit.State() != want {
			t.Fatalf("unit %v, %v; want %v", unit, err, want)
		}
	}
}

func newPickShortFixture(t *testing.T, ref string, lineNo int, ids ...string) (*Consumer, *memory.WorkUnitRepo) {
	t.Helper()
	ctx := context.Background()
	workUnits, pools := memory.NewWorkUnitRepo(), memory.NewWorkPoolRepo()
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: time.Date(2026, 12, 26, 8, 0, 0, 0, time.UTC)}
	path, err := shared.NewPathId("pick-a")
	if err != nil {
		t.Fatal(err)
	}
	enqueue := usecases.NewEnqueueWorkUnit(workUnits, pools, publisher, clock)
	release := usecases.NewReleaseNextWork(pools, workUnits, publisher, clock)
	for _, id := range ids {
		if _, err := enqueue.Execute(ctx, usecases.EnqueueWorkUnitRequest{
			WorkUnitId: id, PathId: path, CPT: shared.NewCPT(clock.At.Add(time.Hour)), Reference: ref, LineNo: lineNo,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range ids {
		if _, err := release.Execute(ctx, usecases.ReleaseNextWorkRequest{PathId: path}); err != nil {
			t.Fatal(err)
		}
	}
	record := usecases.NewRecordCompletion(workUnits, pools, publisher, clock)
	c := (&Consumer{catalogue: testCatalogue()}).WithPickShort(
		usecases.NewApplyPickShortReported(workUnits, record, memory.NewProcessedEventRepo()))
	return c, workUnits
}

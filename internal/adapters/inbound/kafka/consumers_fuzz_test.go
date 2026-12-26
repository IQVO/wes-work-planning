package kafka

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/trace"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/productclassificationcopy"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
)

// The consumers here are wired to the real use cases over the in-memory adapters (nothing is
// faked away that could hide a decoding or dispatch defect). What the fuzzers pin is the
// consumer contract: a message that is not a CloudEvents 1.0 event is skipped or dead-lettered
// byte-for-byte, a handled message is committed (nil), and nothing ever panics the process.

var fuzzEventTypes = []string{
	cloudevents.TypeShiftPlanCommitted,
	cloudevents.TypeStockReserved,
	cloudevents.TypeReservationRevoked,
	cloudevents.TypeTaskCompleted,
	cloudevents.TypeOrderAllocated,
	cloudevents.TypeOrderPartiallyAllocated,
	cloudevents.TypeWorkDemandReleased,
	cloudevents.TypeSlotPlanApproved,
	cloudevents.TypeProductClassified,
	cloudevents.TypeProductPackLevelDeclared,
	cloudevents.TypeProductPackLevelRetired,
	cloudevents.TypeProductPackLevelMeasured,
	cloudevents.TypeReplenishmentRequested,
	cloudevents.TypeReplenishmentCancelled,
	cloudevents.TypeSubsystemCapacityChanged,
	typeWorkReleased,
	typeWorkUnitCompleted,
	typeBacklogThresholdBreached,
	typePathThrottled,
	typeRateDeviationDetected,
	"com.warehouse.wes.somebody.else.Unrelated",
}

func fuzzCloudEvent(id, typ string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

func fuzzSeedData(f *testing.F) {
	f.Add(uint8(0), "ev-1", []byte(`{"building_id":"b","shift_id":"s","path_id":"pick-a","planned_heads":4,"planned_rate":90,"planned_hours":8}`))
	f.Add(uint8(0), "ev-1b", []byte(`{"building_id":"b","shift_id":"s","scheduled_shift_id":12345,"path_id":"pick-a","planned_heads":4,"planned_rate":90,"planned_hours":8}`))
	f.Add(uint8(1), "ev-2", []byte(`{"sku":"SKU-1","quantity":3}`))
	f.Add(uint8(3), "ev-3", []byte(`{"task_id":"t","station_id":"s","work_unit_id":"wu-1"}`))
	f.Add(uint8(4), "ev-4", []byte(`{"order_id":"o","promise_date":"2026-10-09T00:00:00Z","lines":[{"line_no":1,"sku":"S","path_id":"pick-a"}]}`))
	f.Add(uint8(6), "ev-5", []byte(`{"demand_id":"d","work_kind":"TRANSFER_PICK","transfer_ref":"t","path_id":"pick-a","site_id":"x","sku":"S","quantity":1,"cpt":"2026-10-09T00:00:00Z"}`))
	f.Add(uint8(7), "ev-6", []byte(`{"plan_id":"p","site_id":"s","approved_at":"2026-10-08T00:00:00Z","moves":[{"sku":"S","kind":"Assign","to_slot":"A1"}]}`))
	f.Add(uint8(8), "ev-7", []byte(`{"sku":"S","version":1,"dot_hazard_class":10}`))
	f.Add(uint8(9), "ev-8", []byte(`{"sku":"S","gtin":"00012345678905","version":1}`))
	f.Add(uint8(12), "ev-9", []byte(`{"request_id":"r","quantity":-1,"priority":"URGENT"}`))
	f.Add(uint8(14), "ev-10", []byte(`{"kind":"ASRS","id":"a","status":"AVAILABLE"}`))
	f.Add(uint8(15), "ev-11", []byte(`{"path_id":"pick-a"}`))
	f.Add(uint8(3), "ev-12", []byte(`null`))
	f.Add(uint8(4), "ev-13", []byte(`[]`))
	f.Add(uint8(20), "", []byte(`{"lines":{}}`))
}

func fuzzCatalogue() *pathcatalog.Catalogue {
	return pathcatalog.New([]pathcatalog.PathDefinition{
		{Id: "PICK", MatchPrefix: "pick", RequiredCapabilities: []string{"pick"}},
		{Id: "PACK", MatchPrefix: "pack", RequiredCapabilities: []string{"pack"}},
		{Id: "RELOCATE", MatchPrefix: "relocate", Intake: []string{pathcatalog.IntakeSlotRelocation}},
		{Id: "REPLENISH", MatchPrefix: "replenish"},
	})
}

// fuzzHandler is one stream handler of the main Consumer and the event types it acts on.
type fuzzHandler struct {
	name   string
	handle func(context.Context, ce.Event) error
	types  map[string]bool
}

func fuzzMainConsumer() (*Consumer, []fuzzHandler) {
	workUnits := memory.NewWorkUnitRepo()
	pools := memory.NewWorkPoolRepo()
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: time.Date(2026, 10, 8, 13, 0, 0, 0, time.UTC)}
	processed := memory.NewProcessedEventRepo()
	catalogue := fuzzCatalogue()
	enqueue := usecases.NewEnqueueWorkUnit(workUnits, pools, publisher, clock)
	c := &Consumer{
		observeLabor:            usecases.NewObserveLaborPlan(memory.NewLaborPlanViewRepo(), processed),
		observeInventory:        usecases.NewObserveInventoryChange(memory.NewInventoryViewRepo(), processed),
		applyTaskCompleted:      usecases.NewApplyTaskCompleted(usecases.NewRecordCompletion(workUnits, pools, publisher, clock), processed),
		applyOrderAllocated:     usecases.NewApplyOrderAllocated(enqueue, processed, catalogue),
		applyWorkDemandReleased: usecases.NewApplyWorkDemandReleased(enqueue, processed, catalogue),
		applySlotPlanApproved: usecases.NewApplySlotPlanApproved(workUnits, workUnits, pools, memory.NewSlotPlanRepo(),
			processed, catalogue, publisher, clock),
		catalogue: catalogue,
		logger:    slog.New(slog.DiscardHandler),
	}
	set := func(types ...string) map[string]bool {
		m := make(map[string]bool, len(types))
		for _, t := range types {
			m[t] = true
		}
		return m
	}
	return c, []fuzzHandler{
		{"workforce", c.handleWorkforceEvent, set(cloudevents.TypeShiftPlanCommitted)},
		{"inventory", c.handleInventoryEvent, set(cloudevents.TypeStockReserved, cloudevents.TypeReservationRevoked)},
		{"fulfillment", c.handleFulfillmentEvent, set(cloudevents.TypeTaskCompleted)},
		{"order-management", c.handleOrderManagementEvent, set(cloudevents.TypeOrderAllocated, cloudevents.TypeOrderPartiallyAllocated)},
		{"network-demand", c.handleNetworkDemandEvent, set(cloudevents.TypeWorkDemandReleased)},
		{"slotting", c.handleSlottingEvent, set(cloudevents.TypeSlotPlanApproved)},
	}
}

// FuzzConsumerHandlersEventData: a well-formed CloudEvents envelope around ANY data payload never
// panics a stream handler, and an event type a handler does not act on is ignored (nil).
// A handler error for a payload it does act on is the retry-then-dead-letter path (see PBT.md).
func FuzzConsumerHandlersEventData(f *testing.F) {
	fuzzSeedData(f)
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		typ := fuzzEventTypes[int(typeIdx)%len(fuzzEventTypes)]
		raw := fuzzCloudEvent(id, typ, data)
		if raw == nil {
			t.Skip()
		}
		env, err := cloudevents.Decode(raw)
		if err != nil {
			t.Skip() // e.g. an empty id: not a CloudEvent, covered by the dispatch fuzzer
		}
		_, handlers := fuzzMainConsumer()
		for _, h := range handlers {
			err := h.handle(context.Background(), env)
			if !h.types[typ] && err != nil {
				t.Fatalf("%s handler returned %v for the unrelated type %s", h.name, err, typ)
			}
		}
	})
}

// FuzzConsumerDispatchRawMessage: any bytes on a topic never panic the consumer and never make it
// return an error; a message that is not a valid CloudEvent is dead-lettered byte-for-byte exactly
// once and never reaches a handler, a valid one is handed to the handler and not dead-lettered.
func FuzzConsumerDispatchRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add(fuzzCloudEvent("1", cloudevents.TypeTaskCompleted, []byte(`{}`)))
	f.Add([]byte(`{"specversion":"0.3","id":"1","source":"/s","type":"t"}`))
	f.Add([]byte{0x00, 0xff, '{'})
	const topic = cloudevents.TopicFulfillmentEvents
	f.Fuzz(func(t *testing.T, raw []byte) {
		dlq := &fakeDLQ{}
		c := &Consumer{dlqWriters: map[string]dlqWriter{topic: dlq}, logger: slog.New(slog.DiscardHandler)}
		handled := 0
		handle := func(context.Context, ce.Event) error { handled++; return nil }
		ctx := context.Background()
		err := c.dispatch(ctx, ctx, trace.SpanFromContext(ctx), topic, kafkago.Message{Value: raw}, handle)
		if err != nil {
			t.Fatalf("dispatch returned %v for raw %q", err, raw)
		}
		_, decodeErr := cloudevents.Decode(raw)
		if decodeErr != nil {
			if handled != 0 || len(dlq.msgs) != 1 || !bytes.Equal(dlq.msgs[0].Value, raw) {
				t.Fatalf("invalid CloudEvent %q: handled=%d, dead-lettered=%d (want 0 and exactly one byte-identical copy)", raw, handled, len(dlq.msgs))
			}
			return
		}
		if handled != 1 || len(dlq.msgs) != 0 {
			t.Fatalf("valid CloudEvent %q: handled=%d, dead-lettered=%d (want 1 and 0)", raw, handled, len(dlq.msgs))
		}
	})
}

// settleConsumer is one of the broker-fed consumers behind a common "settle one message" seam.
type settleConsumer struct {
	name   string
	settle func(context.Context, kafkago.Message) error
	dlq    *fakeDLQ
}

func fuzzSettleConsumers() []settleConsumer {
	lg := slog.New(slog.DiscardHandler)
	clock := memory.FixedClock{At: time.Date(2026, 10, 17, 9, 31, 0, 0, time.UTC)}

	autoDLQ := &fakeDLQ{}
	auto := newAutomationCapacityConsumer(newFakeReader(), autoDLQ, cloudevents.TopicMaterialFlowControlEvents,
		usecases.NewObserveAutomationCapacity(memory.NewAutomationCapacityRepo(), memory.NewProcessedEventRepo()), lg)

	packDLQ := &fakeDLQ{}
	pack := newPackLevelConsumer(newFakeReader(), packDLQ, cloudevents.TopicProductMasterEvents,
		usecases.NewObservePackLevel(productclassificationcopy.NewMemoryStore(), memory.NewProcessedEventRepo()), lg)

	workUnits, pools, processed := memory.NewWorkUnitRepo(), memory.NewWorkPoolRepo(), memory.NewProcessedEventRepo()
	replDLQ := &fakeDLQ{}
	repl := newReplenishmentConsumer(newFakeReader(), replDLQ, cloudevents.TopicPickFaceReplenishmentEvents,
		usecases.NewApplyReplenishmentRequested(workUnits, pools, processed, fuzzCatalogue(), events.NewLogPublisher(nil), clock),
		usecases.NewApplyReplenishmentCancelled(workUnits, pools, processed, clock), lg)

	classDLQ := &fakeDLQ{}
	class := newProductClassificationConsumer(newFakeReader(),
		usecases.NewObserveProductClassification(productclassificationcopy.NewMemoryStore(), memory.NewProcessedEventRepo()), lg)
	class.retryInitial = time.Millisecond

	return []settleConsumer{
		{"automation-capacity", auto.settle, autoDLQ},
		{"pack-level", pack.settle, packDLQ},
		{"replenishment", repl.settle, replDLQ},
		// The classification consumer has no dead-letter topic: poison is logged and committed past.
		{"product-classification", func(ctx context.Context, m kafkago.Message) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return class.handle(ctx, m)
		}, classDLQ},
	}
}

// FuzzConsumersSettleEventData: a well-formed CloudEvents envelope around ANY data payload never
// panics a consumer and is always committable (nil); whatever is dead-lettered is the original
// message, byte-for-byte, at most once.
func FuzzConsumersSettleEventData(f *testing.F) {
	fuzzSeedData(f)
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		typ := fuzzEventTypes[int(typeIdx)%len(fuzzEventTypes)]
		raw := fuzzCloudEvent(id, typ, data)
		if raw == nil {
			t.Skip()
		}
		for _, c := range fuzzSettleConsumers() {
			if err := c.settle(context.Background(), kafkago.Message{Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v (type %s, data %q)", c.name, err, typ, data)
			}
			if len(c.dlq.msgs) > 1 || (len(c.dlq.msgs) == 1 && !bytes.Equal(c.dlq.msgs[0].Value, raw)) {
				t.Fatalf("%s consumer dead-lettered %d message(s), want at most one byte-identical copy of %q", c.name, len(c.dlq.msgs), raw)
			}
		}
	})
}

// FuzzConsumersSettleRawMessage: any bytes on the topic never panic a consumer and never make it
// return an error; a message that is not a CloudEvent is skipped, not dead-lettered.
func FuzzConsumersSettleRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add(fuzzCloudEvent("1", cloudevents.TypeSubsystemCapacityChanged, []byte(`{}`)))
	f.Add([]byte{0x00, 0xff, '{'})
	f.Fuzz(func(t *testing.T, raw []byte) {
		_, decodeErr := cloudevents.Decode(raw)
		for _, c := range fuzzSettleConsumers() {
			if err := c.settle(context.Background(), kafkago.Message{Value: raw}); err != nil {
				t.Fatalf("%s consumer returned %v for raw %q", c.name, err, raw)
			}
			if decodeErr != nil && len(c.dlq.msgs) != 0 {
				t.Fatalf("%s consumer dead-lettered %q, which is not a CloudEvent (it must be skipped)", c.name, raw)
			}
		}
	})
}

// never-failing analytics fakes: a counting projection and a deduplicating processed set.
type countingProjection struct{ calls int }

func (p *countingProjection) ApplyWorkReleased(context.Context, string, string, time.Time) error {
	p.calls++
	return nil
}

func (p *countingProjection) ApplyWorkUnitCompleted(context.Context, string, string, time.Time) error {
	p.calls++
	return nil
}

func (p *countingProjection) ApplyBacklogThresholdBreached(context.Context, string, string, time.Time) error {
	p.calls++
	return nil
}

func (p *countingProjection) ApplyPathThrottled(context.Context, string, string, time.Time) error {
	p.calls++
	return nil
}

func (p *countingProjection) ApplyRateDeviationDetected(context.Context, string, string, time.Time) error {
	p.calls++
	return nil
}

type dedupeProcessed struct{ seen map[string]bool }

func (p *dedupeProcessed) MarkProcessed(_ context.Context, id string) (bool, error) {
	if p.seen[id] {
		return false, nil
	}
	p.seen[id] = true
	return true, nil
}

func isAnalyticsPoison(err error) bool {
	return errors.Is(err, cloudevents.ErrNotCloudEvent) || strings.HasPrefix(err.Error(), "analytics: decode data:")
}

// FuzzAnalyticsConsumerHandleMessage: any bytes never panic the projector; the only errors are
// deterministic poison (not a CloudEvent, undecodable data); and redelivering the same message
// never projects it a second time.
func FuzzAnalyticsConsumerHandleMessage(f *testing.F) {
	fuzzSeedData(f)
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, data []byte) {
		typ := fuzzEventTypes[int(typeIdx)%len(fuzzEventTypes)]
		for _, raw := range [][]byte{fuzzCloudEvent(id, typ, data), data} {
			if raw == nil {
				continue
			}
			proj := &countingProjection{}
			c := &AnalyticsConsumer{Projection: proj, Processed: &dedupeProcessed{seen: map[string]bool{}}, Logger: slog.New(slog.DiscardHandler)}
			first := c.HandleMessage(context.Background(), raw)
			if first != nil && !isAnalyticsPoison(first) {
				t.Fatalf("HandleMessage returned %v for a never-failing store (raw %q)", first, raw)
			}
			afterFirst := proj.calls
			_ = c.HandleMessage(context.Background(), raw)
			if proj.calls != afterFirst {
				t.Fatalf("redelivery of %q projected again (%d -> %d calls)", raw, afterFirst, proj.calls)
			}
		}
	})
}

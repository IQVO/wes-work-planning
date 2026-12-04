package kafka

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// ADR-0052: the consumer applies SubsystemCapacityChanged exactly as MFC's
// pinned spec publishes it, skips every other type and every non-CloudEvent,
// dead-letters a payload that can never apply, retries a transient store
// failure and never dead-letters a message only shutdown interrupted.

const automationTestTopic = cloudevents.TopicMaterialFlowControlEvents

// flakyUpsert fails the first `failures` Upsert calls.
type flakyUpsert struct {
	ports.AutomationCapacityRepo
	mu       sync.Mutex
	failures int
}

func (r *flakyUpsert) Upsert(ctx context.Context, c automation.Capacity, id string, at time.Time) (bool, error) {
	r.mu.Lock()
	if r.failures > 0 {
		r.failures--
		r.mu.Unlock()
		return false, errors.New("transient store failure")
	}
	r.mu.Unlock()
	return r.AutomationCapacityRepo.Upsert(ctx, c, id, at)
}

type automationFixture struct {
	consumer *AutomationCapacityConsumer
	reader   *fakeReader
	dlq      *fakeDLQ
	repo     *memory.AutomationCapacityRepo
}

func newAutomationFixture(failures int, msgs ...kafkago.Message) automationFixture {
	repo := memory.NewAutomationCapacityRepo()
	observe := usecases.NewObserveAutomationCapacity(&flakyUpsert{AutomationCapacityRepo: repo, failures: failures}, memory.NewProcessedEventRepo())
	reader, dlq := newFakeReader(msgs...), &fakeDLQ{}
	return automationFixture{
		consumer: newAutomationCapacityConsumer(reader, dlq, automationTestTopic, observe, slog.New(slog.DiscardHandler)),
		reader:   reader, dlq: dlq, repo: repo,
	}
}

func (f automationFixture) run(t *testing.T, queued int) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- f.consumer.Run(ctx) }()
	for i := 0; i < queued; i++ {
		select {
		case <-f.reader.committed:
		case err := <-done:
			return err
		case <-ctx.Done():
			t.Fatalf("only %d of %d messages were committed in time", i, queued)
		}
	}
	cancel()
	return <-done
}

func capacityEvent(t *testing.T, id, eventType string, data map[string]any) kafkago.Message {
	t.Helper()
	ex := loadPinnedAsyncAPI(t, pinnedMFCSpec).message(t, subsystemCapacityMsg).Examples[0].Payload
	p := clonePayload(ex)
	p["id"], p["type"] = id, eventType
	if data != nil {
		p["data"] = data
	}
	return kafkago.Message{Topic: automationTestTopic, Key: []byte("AMR_FLEET/AMR1"), Value: goldenJSON(t, p)}
}

func capacityData(kind, status string, measuredAt string) map[string]any {
	return map[string]any{
		"subsystem_kind": kind, "subsystem_id": "X1", "status": status, "units_total": 4, "units_available": 2, "open_work": 1,
		"capacity_per_hour": 10, "buffer_limit": 0, "occupied": 0, "queue_depth": 0, "measured_at": measuredAt,
	}
}

func (f automationFixture) snapshot(t *testing.T, kind automation.Kind, id string) []automation.Capacity {
	t.Helper()
	got, err := f.repo.Snapshot(context.Background(), []automation.Binding{{Kind: kind, ID: id}})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestAutomationConsumer_GoldenExampleIsStored(t *testing.T) {
	ex := loadPinnedAsyncAPI(t, pinnedMFCSpec).message(t, subsystemCapacityMsg).Examples[0].Payload
	f := newAutomationFixture(0, kafkago.Message{Topic: automationTestTopic, Value: goldenJSON(t, ex)})
	if err := f.run(t, 1); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got := f.snapshot(t, automation.KindAMRFleet, "AMR1")
	if len(got) != 1 || got[0].Status != automation.StatusUnavailable || got[0].OpenWork != 3 {
		t.Fatalf("snapshot = %+v, want the golden UNAVAILABLE / open_work 3", got)
	}
	if f.dlq.count() != 0 {
		t.Fatalf("dead letters = %d, want 0", f.dlq.count())
	}
}

func TestAutomationConsumer_OtherMFCTypesAndNonCloudEventsAreSkippedNotDeadLettered(t *testing.T) {
	other := capacityEvent(t, "e-other", "com.warehouse.wes.material-flow-control.containertrack.ContainerSentToClarification", nil)
	flat := kafkago.Message{Topic: automationTestTopic, Value: []byte(`{"subsystem_kind":"ASRS"}`)}
	notJSON := kafkago.Message{Topic: automationTestTopic, Value: []byte(`nope`)}
	f := newAutomationFixture(0, other, flat, notJSON)
	if err := f.run(t, 3); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if f.dlq.count() != 0 {
		t.Fatalf("dead letters = %d, want 0 (skips are not dead letters)", f.dlq.count())
	}
	if got := f.snapshot(t, automation.KindAMRFleet, "AMR1"); len(got) != 0 {
		t.Fatalf("a skipped type changed the read model: %+v", got)
	}
}

func TestAutomationConsumer_PoisonIsDeadLetteredAtOnce(t *testing.T) {
	unknownKind := capacityEvent(t, "e-kind", cloudevents.TypeSubsystemCapacityChanged, capacityData("CONVEYOR", "AVAILABLE", "2026-12-04T08:00:00Z"))
	badStatus := capacityEvent(t, "e-status", cloudevents.TypeSubsystemCapacityChanged, capacityData("ASRS", "DOWN", "2026-12-04T08:00:00Z"))
	badData := capacityEvent(t, "e-data", cloudevents.TypeSubsystemCapacityChanged, map[string]any{"units_total": "many"})
	f := newAutomationFixture(0, unknownKind, badStatus, badData)
	if err := f.run(t, 3); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if f.dlq.count() != 3 {
		t.Fatalf("dead letters = %d, want 3", f.dlq.count())
	}
}

func TestAutomationConsumer_TransientFailureIsRetried(t *testing.T) {
	f := newAutomationFixture(2, capacityEvent(t, "e-retry", cloudevents.TypeSubsystemCapacityChanged, capacityData("ASRS", "UNAVAILABLE", "2026-12-04T08:00:00Z")))
	if err := f.run(t, 1); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if f.dlq.count() != 0 {
		t.Fatalf("dead letters = %d, want 0 after a successful retry", f.dlq.count())
	}
	if got := f.snapshot(t, automation.KindASRS, "X1"); len(got) != 1 {
		t.Fatalf("snapshot = %+v, want the retried snapshot stored", got)
	}
}

func TestAutomationConsumer_ExhaustedRetriesDeadLetter(t *testing.T) {
	f := newAutomationFixture(100, capacityEvent(t, "e-dead", cloudevents.TypeSubsystemCapacityChanged, capacityData("ASRS", "UNAVAILABLE", "2026-12-04T08:00:00Z")))
	if err := f.run(t, 1); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if f.dlq.count() != 1 {
		t.Fatalf("dead letters = %d, want 1 after exhausted retries", f.dlq.count())
	}
}

func TestAutomationConsumer_LastWriteWinsAndRedeliveryIsHarmless(t *testing.T) {
	newer := capacityEvent(t, "e-new", cloudevents.TypeSubsystemCapacityChanged, capacityData("ASRS", "UNAVAILABLE", "2026-12-04T08:05:00Z"))
	older := capacityEvent(t, "e-old", cloudevents.TypeSubsystemCapacityChanged, capacityData("ASRS", "AVAILABLE", "2026-12-04T08:00:00Z"))
	f := newAutomationFixture(0, newer, older, newer)
	if err := f.run(t, 3); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got := f.snapshot(t, automation.KindASRS, "X1")
	if len(got) != 1 || got[0].Status != automation.StatusUnavailable {
		t.Fatalf("snapshot = %+v, want the newer UNAVAILABLE", got)
	}
}

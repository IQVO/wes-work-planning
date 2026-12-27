package kafka

import (
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0063: the count stream is pinned to inventory-storage's own spec
// examples; only CountTaskRaised and CountTaskCompleted act.

func countExample(t *testing.T, message string) []byte {
	t.Helper()
	msg := loadPinnedAsyncAPI(t, pinnedInventorySpec).message(t, message)
	if len(msg.Examples) == 0 {
		t.Fatalf("pinned inventory-storage spec documents %s without examples", message)
	}
	raw, err := json.Marshal(msg.Examples[0].Payload)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type countConsumerFixture struct {
	consumer  *CountConsumer
	reader    *fakeReader
	dlq       *fakeDLQ
	workUnits *memory.WorkUnitRepo
}

func newCountConsumerFixture(failures int, msgs ...kafkago.Message) countConsumerFixture {
	workUnits := memory.NewWorkUnitRepo()
	flaky := &flakyFindWorkUnits{WorkUnitRepo: workUnits, failures: failures}
	pools := memory.NewWorkPoolRepo()
	processed := memory.NewProcessedEventRepo()
	clock := memory.FixedClock{At: time.Date(2026, 8, 21, 22, 0, 0, 0, time.UTC)}
	catalogue := pathcatalog.New([]pathcatalog.PathDefinition{{Id: "COUNT", MatchPrefix: "count"}})
	raised := usecases.NewApplyCountTaskRaised(flaky, pools, processed, catalogue, events.NewLogPublisher(nil), clock)
	completed := usecases.NewApplyCountTaskCompleted(flaky, pools, processed, clock)
	reader := newFakeReader(msgs...)
	dlq := &fakeDLQ{}
	return countConsumerFixture{
		consumer: newCountConsumer(reader, dlq, cloudevents.TopicInventoryEvents, raised, completed, slog.New(slog.DiscardHandler)),
		reader:   reader, dlq: dlq, workUnits: workUnits,
	}
}

func countMsg(value []byte) kafkago.Message {
	return kafkago.Message{Topic: cloudevents.TopicInventoryEvents, Value: value}
}

func TestPinnedAsyncAPICoversSubscriptions_CountTaskEvents(t *testing.T) {
	types := loadPinnedAsyncAPI(t, pinnedInventorySpec)
	for name, want := range map[string]string{
		"CountTaskRaised":    cloudevents.TypeCountTaskRaised,
		"CountTaskCompleted": cloudevents.TypeCountTaskCompleted,
	} {
		env, err := cloudevents.Decode(countExample(t, name))
		if err != nil || env.Type() != want {
			t.Fatalf("%s example: type %q, %v; want %q", name, env.Type(), err, want)
		}
		if names, _ := types.channelMessageNames(t, cloudevents.TopicInventoryEvents); !slices.Contains(names, name) {
			t.Fatalf("channel does not document %s: %v", name, names)
		}
	}
}

func TestCountConsumer_PlansThenWithdrawsFromTheProducerExamples(t *testing.T) {
	f := newCountConsumerFixture(0)
	ctx := context.Background()
	if err := f.consumer.handle(ctx, countMsg(countExample(t, "CountTaskRaised"))); err != nil {
		t.Fatal(err)
	}
	u, err := f.workUnits.FindById(ctx, "count-ct-1")
	if err != nil || u.State() != workunit.Pending || !u.CPT().Time().Equal(time.Date(2026, 8, 22, 22, 0, 0, 0, time.UTC)) {
		t.Fatalf("unit = %+v, %v", u, err)
	}
	count, _ := u.Count()
	if count != (workunit.CountWork{TaskId: "ct-1", Bin: "WH1-STOR-AMB-A01-01-01-A", Reason: "MANUAL"}) || u.SiteId() != "WH1" {
		t.Fatalf("count = %+v site %q", count, u.SiteId())
	}
	// The examples share one CloudEvents id; a completion has its own.
	completed := []byte(`{"specversion":"1.0","id":"c-1","source":"/warehouse/inventory-storage","type":"` + cloudevents.TypeCountTaskCompleted +
		`","subject":"WH1-STOR-AMB-A01-01-01-A","time":"2026-08-21T22:00:00Z","datacontenttype":"application/json","dataschema":"urn:warehouse:inventory-storage:events:CountTaskCompleted:v1","data":{"count_task_id":"ct-1","bin":"WH1-STOR-AMB-A01-01-01-A","outcome":"MATCH"}}`)
	if err := f.consumer.handle(ctx, countMsg(completed)); err != nil {
		t.Fatal(err)
	}
	if u, _ := f.workUnits.FindById(ctx, "count-ct-1"); u.State() != workunit.Cancelled {
		t.Fatalf("state = %s", u.State())
	}
}

func TestCountConsumer_SettlesEveryOtherMessage(t *testing.T) {
	envelope := func(data string) []byte {
		return []byte(`{"specversion":"1.0","id":"x-1","source":"/warehouse/inventory-storage","type":"` + cloudevents.TypeCountTaskRaised +
			`","subject":"B","time":"2026-08-21T22:00:00Z","datacontenttype":"application/json","dataschema":"urn:warehouse:inventory-storage:events:CountTaskRaised:v1","data":` + data + `}`)
	}
	cases := []struct {
		name     string
		value    []byte
		failures int
		dlq      int
	}{
		{"not a CloudEvent", []byte(`{"event_type":"CountTaskRaised"}`), 0, 0},
		{"a type this consumer ignores", countExample(t, "StockReserved"), 0, 0},
		{"undecodable data", envelope(`"nope"`), 0, 1},
		{"invalid task", envelope(`{"count_task_id":"ct-1"}`), 0, 1},
		{"transient failure is retried", countExample(t, "CountTaskRaised"), 1, 0},
		{"persistent failure is dead-lettered", countExample(t, "CountTaskRaised"), 100, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newCountConsumerFixture(tc.failures)
			if err := f.consumer.settle(context.Background(), countMsg(tc.value)); err != nil {
				t.Fatal(err)
			}
			if got := f.dlq.count(); got != tc.dlq {
				t.Fatalf("dead letters = %d, want %d", got, tc.dlq)
			}
		})
	}
}

// Run commits after the effect, returns nil on shutdown, and does not commit a
// message whose dead-letter publish failed.
func TestCountConsumer_Run(t *testing.T) {
	f := newCountConsumerFixture(0, countMsg(countExample(t, "CountTaskRaised")))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.consumer.Run(ctx) }()
	<-f.reader.committed
	cancel()
	if err := <-done; err != nil || f.reader.commitCount() != 1 {
		t.Fatalf("Run = %v, commits = %d", err, f.reader.commitCount())
	}

	broken := newCountConsumerFixture(100, countMsg(countExample(t, "CountTaskRaised")))
	broken.consumer.dlq = failingDLQ{}
	if err := broken.consumer.Run(context.Background()); err == nil || broken.reader.commitCount() != 0 {
		t.Fatalf("Run = %v, commits = %d, want an error and no commit", err, broken.reader.commitCount())
	}
}

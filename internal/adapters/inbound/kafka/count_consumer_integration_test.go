//go:build integration

package kafka_test

import (
	"context"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"

	inboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0063 on a real Kafka broker and a real Postgres: a CountTaskRaised
// becomes a stored COUNT unit that reads back whole, and its
// CountTaskCompleted withdraws it.
func TestCountConsumer_KafkaAndPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	pool := startAtomicityPostgres(t, ctx)
	container, err := tckafka.Run(ctx, "confluentinc/confluent-local:7.6.1", tckafka.WithClusterID("wes-count-itest"))
	if err != nil {
		t.Fatalf("start Kafka container: %v", err)
	}
	testcontainers.CleanupContainer(t, container)
	brokers, err := container.Brokers(ctx)
	if err != nil {
		t.Fatalf("Kafka brokers: %v", err)
	}

	topic := "warehouse.inventory.events.count-itest"
	if err := createTopics(ctx, brokers, topic, topic+".dlq"); err != nil {
		t.Fatalf("create Kafka topics: %v", err)
	}

	workUnits := postgres.NewWorkUnitRepo(pool)
	pools := postgres.NewWorkPoolRepo(pool)
	processed := postgres.NewProcessedEventRepo(pool)
	uow := postgres.NewUnitOfWork(pool)
	publisher := postgres.NewOutboxPublisher(pool)
	clock := memory.SystemClock{}
	catalogue := pathcatalog.New([]pathcatalog.PathDefinition{{Id: "COUNT", MatchPrefix: "count"}})
	consumer := inboundkafka.NewCountConsumerForTopic(brokers, "count-itest", topic,
		usecases.NewApplyCountTaskRaised(workUnits, pools, processed, catalogue, publisher, clock).WithUnitOfWork(uow),
		usecases.NewApplyCountTaskCompleted(workUnits, pools, processed, clock).WithUnitOfWork(uow), nil)
	defer func() { _ = consumer.Close() }()
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(runCtx) }()
	defer func() {
		stop()
		<-done
	}()

	writer := &kafkago.Writer{Addr: kafkago.TCP(brokers...), Topic: topic}
	defer func() { _ = writer.Close() }()
	event := func(id, name, data string) kafkago.Message {
		return kafkago.Message{Key: []byte("BIN-1"), Value: []byte(`{"specversion":"1.0","id":"` + id + `","source":"/warehouse/inventory-storage",` +
			`"type":"com.warehouse.wms.inventory-storage.count.` + name + `","subject":"BIN-1","time":"2026-08-21T22:00:00Z",` +
			`"datacontenttype":"application/json","dataschema":"urn:warehouse:inventory-storage:events:` + name + `:v1","data":` + data + `}`)}
	}
	await := func(want workunit.State) *workunit.WorkUnit {
		t.Helper()
		for {
			unit, err := workUnits.FindById(ctx, "count-ct-1")
			if err == nil && unit.State() == want {
				return unit
			}
			if ctx.Err() != nil {
				t.Fatalf("unit never reached %s: %v", want, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}

	if err := writer.WriteMessages(ctx, event("e-1", "CountTaskRaised",
		`{"count_task_id":"ct-1","site_code":"WH1","bin":"BIN-1","sku":"SKU-1","reason":"CADENCE","due_at":"2026-08-22T22:00:00Z","blind":true}`)); err != nil {
		t.Fatal(err)
	}
	count, ok := await(workunit.Pending).Count()
	if !ok || count != (workunit.CountWork{TaskId: "ct-1", Bin: "BIN-1", SKU: "SKU-1", Reason: "CADENCE"}) {
		t.Fatalf("stored count = %+v, %v", count, ok)
	}
	if err := writer.WriteMessages(ctx, event("e-2", "CountTaskCompleted", `{"count_task_id":"ct-1","bin":"BIN-1","outcome":"MATCH"}`)); err != nil {
		t.Fatal(err)
	}
	await(workunit.Cancelled)
}

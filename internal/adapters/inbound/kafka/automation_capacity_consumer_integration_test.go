//go:build integration

package kafka_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	inboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// ADR-0052 end to end on a real Kafka broker and a real Postgres
// (testcontainers): the real AutomationCapacityConsumer over the real
// postgres UnitOfWork, processed-event repo and read model.

func capacityEventJSON(t *testing.T, id, kind, subsystem, status, measuredAt string) []byte {
	t.Helper()
	return mustCloudEventJSON(t, id, cloudevents.TypeSubsystemCapacityChanged, "material-flow-control", map[string]any{
		"subsystem_kind": kind, "subsystem_id": subsystem, "status": status, "units_total": 4, "units_available": 2, "open_work": 1,
		"capacity_per_hour": 10, "buffer_limit": 0, "occupied": 0, "queue_depth": 0, "measured_at": measuredAt,
	})
}

func TestAutomationCapacityConsumer_Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 280*time.Second)
	defer cancel()
	env := startReplEnv(t, ctx)

	suffix := time.Now().UnixNano()
	s := replStack{
		topic: fmt.Sprintf("%s.itest-automation-%d", cloudevents.TopicMaterialFlowControlEvents, suffix),
		group: fmt.Sprintf("wes-automation-itest-%d", suffix),
	}
	s.dlq = s.topic + ".dlq"
	if err := createTopics(env.ctx, env.brokers, s.topic, s.dlq); err != nil {
		t.Fatalf("create topics: %v", err)
	}
	repo := postgres.NewAutomationCapacityRepo(env.pool)
	observe := usecases.NewObserveAutomationCapacity(repo, postgres.NewProcessedEventRepo(env.pool)).WithUnitOfWork(postgres.NewUnitOfWork(env.pool))
	consumer := inboundkafka.NewAutomationCapacityConsumerForTopic(env.brokers, s.group, s.topic, observe, slog.New(slog.DiscardHandler))
	runCtx, stop := context.WithCancel(env.ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = consumer.Run(runCtx) }()
	t.Cleanup(func() { stop(); <-done; _ = consumer.Close() })

	other := mustCloudEventJSON(t, "evt-other", "com.warehouse.wes.material-flow-control.transport.TransportCompleted", "material-flow-control", map[string]any{"x": 1})
	s.send(t, env, "ASRS/A1", true,
		capacityEventJSON(t, "evt-1", "ASRS", "A1", "AVAILABLE", "2026-12-04T08:00:00Z"),
		capacityEventJSON(t, "evt-2", "ASRS", "A1", "UNAVAILABLE", "2026-12-04T08:05:00Z"),
		capacityEventJSON(t, "evt-old", "ASRS", "A1", "AVAILABLE", "2026-12-04T08:01:00Z"), // older: dropped
		capacityEventJSON(t, "evt-2", "ASRS", "A1", "UNAVAILABLE", "2026-12-04T08:05:00Z"), // redelivery
		other,
		capacityEventJSON(t, "evt-bad", "CONVEYOR", "C1", "AVAILABLE", "2026-12-04T08:06:00Z"), // poison
		capacityEventJSON(t, "evt-st", "STATION", "ST1", "DEGRADED", "2026-12-04T08:07:00Z"),
	)
	s.assertCommitted(t, env, 7)

	got, err := repo.Snapshot(env.ctx, []automation.Binding{{Kind: automation.KindASRS, ID: "A1"}, {Kind: automation.KindStation, ID: "ST1"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Status != automation.StatusUnavailable || got[1].Status != automation.StatusDegraded {
		t.Fatalf("snapshot = %+v, want ASRS A1 UNAVAILABLE (last write wins) and STATION ST1 DEGRADED", got)
	}
	dead := s.deadLetters(t, env, 1)
	if dlqHeader(dead[0], "x-dlq-error") == "" {
		t.Errorf("dead letter carries no error header: %+v", dead[0].Headers)
	}
}

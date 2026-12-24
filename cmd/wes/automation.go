package main

import (
	"context"
	"time"

	inboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// startAutomationCapacityConsumer starts the SubsystemCapacityChanged
// consumer (ADR-0052) when AUTOMATION_CAPACITY_MODE is observe or enforce.
// With the default off it starts nothing, so the pod is byte-identical to
// one without this feature: no consumer group, no read of the topic.
func (s *serving) startAutomationCapacityConsumer() {
	if !s.automation.Enabled() {
		return
	}
	observe := usecases.NewObserveAutomationCapacity(s.repos.automationCapacity, s.repos.processedEvts).
		WithUnitOfWork(s.repos.uow).WithMetrics(telemetry.NewAutomationMetrics())
	consumer := inboundkafka.NewAutomationCapacityConsumer(brokerList(s.kafkaBrokers), s.automation.GroupID, observe, s.logger)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.consumerStopped(ctx, "automation capacity consumer", consumer.Run(ctx))
	}()
	s.logger.Info("consuming automation capacity", "mode", string(s.automation.Mode), "topic", cloudevents.TopicMaterialFlowControlEvents, "group_id", s.automation.GroupID, "open_work_factor", s.automation.Config.OpenWorkFactor)
	s.stopAutomation = func(waitCtx context.Context) {
		cancel()
		waitDone(waitCtx, s.logger, "automation capacity consumer", done)
		_ = consumer.Close()
	}
}

// stopAutomationCapacityConsumer cancels the consumer and waits (bounded by
// ctx) for in-flight handling. Safe when it never started.
func (s *serving) stopAutomationCapacityConsumer(ctx context.Context) {
	if s.stopAutomation == nil {
		return
	}
	stop := s.stopAutomation
	s.stopAutomation = nil
	stop(ctx)
}

// stopAutomationCapacityConsumerBounded is the error-exit variant with its
// own deadline.
func (s *serving) stopAutomationCapacityConsumerBounded() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.stopAutomationCapacityConsumer(ctx)
}

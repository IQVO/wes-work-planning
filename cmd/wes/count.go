package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	inboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// Environment of count work (ADR-0063).
const (
	countModeEnv  = "COUNT_MODE"
	countGroupEnv = "COUNT_CONSUMER_GROUP"

	countModeOff   = "off"
	countModeKafka = "kafka"
)

// countConfig is what COUNT_MODE selected; the zero value is off.
type countConfig struct {
	enabled bool
	groupID string
}

// loadCountConfig validates COUNT_MODE (unset or off: nothing is consumed) and,
// for kafka, the stable consumer group and the brokers.
func loadCountConfig(getenv func(string) string, kafkaBrokers string) (countConfig, error) {
	mode := strings.ToLower(strings.TrimSpace(getenv(countModeEnv)))
	if mode == "" || mode == countModeOff {
		return countConfig{}, nil
	}
	if mode != countModeKafka {
		return countConfig{}, fmt.Errorf("%s=%q is not supported: use %s or %s", countModeEnv, mode, countModeOff, countModeKafka)
	}
	group := strings.TrimSpace(getenv(countGroupEnv))
	if group == "" {
		return countConfig{}, fmt.Errorf("%s is required when %s=%s: a stable consumer group shared by every replica", countGroupEnv, countModeEnv, countModeKafka)
	}
	if strings.TrimSpace(kafkaBrokers) == "" {
		return countConfig{}, errors.New("KAFKA_BROKERS is required by the count consumer")
	}
	return countConfig{enabled: true, groupID: group}, nil
}

// loadOptInModes reads the opt-in modes of the api binary: PICK_SOURCE_MODE
// (ADR-0053) and COUNT_MODE (ADR-0063).
func loadOptInModes(kafkaBrokers string) (usecases.PickSourceMode, countConfig, error) {
	pickSource, err := loadPickSourceMode(os.Getenv)
	if err != nil {
		return pickSource, countConfig{}, err
	}
	count, err := loadCountConfig(os.Getenv, kafkaBrokers)
	return pickSource, count, err
}

// startCountConsumer starts the CountTaskRaised / CountTaskCompleted consumer
// when COUNT_MODE=kafka; with the default off it starts nothing.
func (s *serving) startCountConsumer() {
	if !s.count.enabled {
		return
	}
	raised := usecases.NewApplyCountTaskRaised(s.repos.workUnits, s.repos.pools, s.repos.processedEvts, s.catalogue, s.publisher, s.clock).
		WithUnitOfWork(s.repos.uow)
	completed := usecases.NewApplyCountTaskCompleted(s.repos.workUnits, s.repos.pools, s.repos.processedEvts, s.clock).WithUnitOfWork(s.repos.uow)
	consumer := inboundkafka.NewCountConsumer(brokerList(s.kafkaBrokers), s.count.groupID, raised, completed, s.logger)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.consumerStopped(ctx, "count consumer", consumer.Run(ctx))
	}()
	s.logger.Info("consuming count tasks", "topic", cloudevents.TopicInventoryEvents, "group_id", s.count.groupID)
	s.stopCount = func(waitCtx context.Context) {
		cancel()
		waitDone(waitCtx, s.logger, "count consumer", done)
		_ = consumer.Close()
	}
}

// stopCountConsumer cancels the consumer and waits (bounded by ctx) for
// in-flight handling. Safe when it never started.
func (s *serving) stopCountConsumer(ctx context.Context) {
	if s.stopCount == nil {
		return
	}
	stop := s.stopCount
	s.stopCount = nil
	stop(ctx)
}

// stopCountConsumerBounded is the error-exit variant with its own deadline.
func (s *serving) stopCountConsumerBounded() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.stopCountConsumer(ctx)
}

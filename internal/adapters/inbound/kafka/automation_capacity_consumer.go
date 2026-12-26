package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/cenkalti/backoff/v4"
	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/otelkafka"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// errBadAutomationPayload marks a SubsystemCapacityChanged whose `data`
// cannot be decoded or names a kind/status this contract does not define:
// deterministic poison, never retried.
var errBadAutomationPayload = errors.New("malformed subsystem capacity event payload")

// AutomationCapacityConsumer feeds the automation_capacity read model from
// material-flow-control's warehouse.material-flow-control.events (ADR-0052).
//
//   - It dispatches on the FULL CloudEvents type; the other MFC types (and any
//     later one) are committed past untouched, never dead-lettered.
//   - A message that is not a valid CloudEvent is WARN-logged and committed
//     past.
//   - The use case claims the CloudEvents id and writes in ONE atomic scope; a
//     payload that can never apply is dead-lettered at once, any other error
//     is retried with jittered backoff up to maxHandlerAttempts, then the raw
//     message goes to "<topic>.dlq" and the offset is committed.
//   - The offset is committed only after success, and a message only
//     shutdown interrupted is never dead-lettered.
type AutomationCapacityConsumer struct {
	reader  messageReader
	dlq     dlqWriter
	topic   string
	observe *usecases.ObserveAutomationCapacity
	logger  *slog.Logger
}

// NewAutomationCapacityConsumer reads cloudevents.TopicMaterialFlowControlEvents
// under groupID: a STABLE group shared by every replica, read by cmd/wes from
// AUTOMATION_CAPACITY_CONSUMER_GROUP (never a literal).
func NewAutomationCapacityConsumer(brokers []string, groupID string, observe *usecases.ObserveAutomationCapacity, logger *slog.Logger) *AutomationCapacityConsumer {
	return NewAutomationCapacityConsumerForTopic(brokers, groupID, cloudevents.TopicMaterialFlowControlEvents, observe, logger)
}

// NewAutomationCapacityConsumerForTopic overrides the topic so integration
// tests can use an isolated topic and dead-letter topic.
func NewAutomationCapacityConsumerForTopic(brokers []string, groupID, topic string, observe *usecases.ObserveAutomationCapacity, logger *slog.Logger) *AutomationCapacityConsumer {
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: brokers,
		GroupID: groupID,
		Topic:   topic,
		// A brand-new group starts at the beginning: MFC publishes on change
		// only, so the last snapshot of each subsystem is the whole state.
		StartOffset: kafkago.FirstOffset,
	})
	return newAutomationCapacityConsumer(reader, newDLQWriter(brokers, topic), topic, observe, logger)
}

func newAutomationCapacityConsumer(reader messageReader, dlq dlqWriter, topic string, observe *usecases.ObserveAutomationCapacity, logger *slog.Logger) *AutomationCapacityConsumer {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &AutomationCapacityConsumer{reader: reader, dlq: dlq, topic: topic, observe: observe, logger: logger}
}

// Close releases the reader and the dead-letter writer.
func (c *AutomationCapacityConsumer) Close() error {
	return errors.Join(c.reader.Close(), c.dlq.Close())
}

// Run consumes until ctx is cancelled (returning nil) or the reader or the
// dead-letter topic fails.
func (c *AutomationCapacityConsumer) Run(ctx context.Context) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("automation capacity consumer: fetch: %w", err)
		}
		if err := c.settle(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("automation capacity consumer: commit: %w", err)
		}
	}
}

func (c *AutomationCapacityConsumer) settle(ctx context.Context, msg kafkago.Message) error {
	err := c.handle(ctx, msg)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	logCtx := spanContextOf(ctx, err)
	c.logger.ErrorContext(logCtx, "automation capacity event failed, sending to dead-letter topic",
		"topic", c.topic, "partition", msg.Partition, "offset", msg.Offset, "dlq_topic", c.topic+dlqTopicSuffix, "error", sanitizeErr(err))
	if dlqErr := c.sendToDeadLetter(logCtx, msg, err); dlqErr != nil {
		return fmt.Errorf("automation capacity consumer: publish to dead-letter topic: %w", dlqErr)
	}
	return nil
}

func (c *AutomationCapacityConsumer) handle(ctx context.Context, msg kafkago.Message) error {
	msgCtx, span := otelkafka.StartConsumeSpan(otelkafka.Extract(ctx, &msg), c.topic,
		semconv.MessagingKafkaOffset(int(msg.Offset)),
		semconv.MessagingDestinationPartitionID(strconv.Itoa(msg.Partition)),
	)
	defer span.End()

	env, err := cloudevents.Decode(msg.Value)
	if err != nil {
		recordSpanError(span, err)
		c.logger.WarnContext(msgCtx, "skipping a message that is not a valid CloudEvent on the material-flow-control topic",
			"topic", c.topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
		return nil
	}
	span.SetAttributes(attribute.String("messaging.message.id", env.ID()), attribute.String("cloudevents.event_type", env.Type()))
	if env.Type() != cloudevents.TypeSubsystemCapacityChanged {
		return nil
	}
	if err := c.applyWithRetry(msgCtx, env); err != nil {
		recordSpanError(span, err)
		return withSpan(err, span)
	}
	return nil
}

func (c *AutomationCapacityConsumer) applyWithRetry(ctx context.Context, env ce.Event) error {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(retryInitialInterval),
		backoff.WithMaxInterval(retryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxHandlerAttempts-1), ctx)
	return backoff.Retry(func() error {
		err := c.apply(ctx, env)
		if err != nil && errors.Is(err, errBadAutomationPayload) {
			return backoff.Permanent(err)
		}
		return err
	}, bounded)
}

func (c *AutomationCapacityConsumer) apply(ctx context.Context, env ce.Event) error {
	var data subsystemCapacityChangedData
	if err := cloudevents.DataAs(env, &data); err != nil {
		return fmt.Errorf("%w: %w", errBadAutomationPayload, err)
	}
	capacity, err := data.toCapacity()
	if err != nil {
		return fmt.Errorf("%w: %w", errBadAutomationPayload, err)
	}
	outcome, err := c.observe.Execute(ctx, usecases.ObserveAutomationCapacityRequest{EventId: env.ID(), Capacity: capacity, ReceivedAt: time.Now().UTC()})
	if err != nil {
		return err
	}
	c.logger.InfoContext(ctx, "SubsystemCapacityChanged handled",
		"event_id", sanitizeLog(env.ID()), "subsystem", sanitizeLog(capacity.Binding().Key()), "status", sanitizeLog(string(capacity.Status)), "outcome", outcome.String())
	return nil
}

// sendToDeadLetter publishes the raw message to "<topic>.dlq" with error
// context as headers.
func (c *AutomationCapacityConsumer) sendToDeadLetter(ctx context.Context, msg kafkago.Message, cause error) error {
	return writeDLQ(ctx, c.dlq, deadLetterMessage(c.topic, msg, cause))
}

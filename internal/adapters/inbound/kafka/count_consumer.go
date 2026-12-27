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
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// countTaskRaisedData is inventory-storage's CountTaskRaised payload, only the
// fields this context plans from (`blind` is not needed: no expected quantity
// is ever carried).
type countTaskRaisedData struct {
	CountTaskId string    `json:"count_task_id"`
	SiteCode    string    `json:"site_code"`
	Bin         string    `json:"bin"`
	SKU         string    `json:"sku"`
	Reason      string    `json:"reason"`
	DueAt       time.Time `json:"due_at"`
}

// countTaskCompletedData is inventory-storage's CountTaskCompleted payload.
type countTaskCompletedData struct {
	CountTaskId string `json:"count_task_id"`
}

// errBadCountPayload marks a handled type whose `data` cannot be decoded.
var errBadCountPayload = errors.New("malformed count task event payload")

// CountConsumer feeds COUNT work from inventory-storage's
// warehouse.inventory.events (ADR-0063). It dispatches on the FULL type
// (CountTaskRaised, CountTaskCompleted; every other type is committed past),
// skips what is not a CloudEvent with a WARN, retries transient failures,
// dead-letters the rest to "<topic>.dlq" and commits only after success.
type CountConsumer struct {
	reader    messageReader
	dlq       dlqWriter
	topic     string
	raised    *usecases.ApplyCountTaskRaised
	completed *usecases.ApplyCountTaskCompleted
	logger    *slog.Logger
}

// NewCountConsumer reads cloudevents.TopicInventoryEvents under its own
// STABLE groupID (COUNT_CONSUMER_GROUP).
func NewCountConsumer(brokers []string, groupID string, raised *usecases.ApplyCountTaskRaised, completed *usecases.ApplyCountTaskCompleted, logger *slog.Logger) *CountConsumer {
	return NewCountConsumerForTopic(brokers, groupID, cloudevents.TopicInventoryEvents, raised, completed, logger)
}

// NewCountConsumerForTopic overrides the topic so integration tests can use an
// isolated topic and dead-letter topic.
func NewCountConsumerForTopic(brokers []string, groupID, topic string, raised *usecases.ApplyCountTaskRaised, completed *usecases.ApplyCountTaskCompleted, logger *slog.Logger) *CountConsumer {
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers: brokers,
		GroupID: groupID,
		Topic:   topic,
		// A new group reads from the beginning: every task still open is
		// work to plan, and a later completion withdraws the settled ones.
		StartOffset: kafkago.FirstOffset,
	})
	return newCountConsumer(reader, newDLQWriter(brokers, topic), topic, raised, completed, logger)
}

func newCountConsumer(reader messageReader, dlq dlqWriter, topic string, raised *usecases.ApplyCountTaskRaised, completed *usecases.ApplyCountTaskCompleted, logger *slog.Logger) *CountConsumer {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &CountConsumer{reader: reader, dlq: dlq, topic: topic, raised: raised, completed: completed, logger: logger}
}

// Close releases the reader and the dead-letter writer.
func (c *CountConsumer) Close() error {
	return errors.Join(c.reader.Close(), c.dlq.Close())
}

// Run consumes until ctx is cancelled (returning nil) or the reader or the
// dead-letter topic fails.
func (c *CountConsumer) Run(ctx context.Context) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, context.Canceled) {
				return nil
			}
			return fmt.Errorf("count consumer: fetch: %w", err)
		}
		if err := c.settle(ctx, msg); err != nil {
			if ctx.Err() != nil {
				// Nothing was committed: the message is redelivered.
				return nil
			}
			return err
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("count consumer: commit: %w", err)
		}
	}
}

// settle handles msg and dead-letters it when handling failed for good. A
// message only shutdown interrupted is never dead-lettered.
func (c *CountConsumer) settle(ctx context.Context, msg kafkago.Message) error {
	err := c.handle(ctx, msg)
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	logCtx := spanContextOf(ctx, err)
	c.logger.ErrorContext(logCtx, "count task event failed, sending to dead-letter topic",
		"topic", c.topic, "partition", msg.Partition, "offset", msg.Offset, "dlq_topic", c.topic+dlqTopicSuffix, "error", sanitizeErr(err))
	if dlqErr := writeDLQ(logCtx, c.dlq, deadLetterMessage(c.topic, msg, err)); dlqErr != nil {
		return fmt.Errorf("count consumer: publish to dead-letter topic: %w", dlqErr)
	}
	return nil
}

// handle processes one message inside a "kafka.consume <topic>" span; nil
// means the message may be committed.
func (c *CountConsumer) handle(ctx context.Context, msg kafkago.Message) error {
	msgCtx, span := otelkafka.StartConsumeSpan(otelkafka.Extract(ctx, &msg), c.topic,
		semconv.MessagingKafkaOffset(int(msg.Offset)),
		semconv.MessagingDestinationPartitionID(strconv.Itoa(msg.Partition)),
	)
	defer span.End()

	env, err := cloudevents.Decode(msg.Value)
	if err != nil {
		recordSpanError(span, err)
		c.logger.WarnContext(msgCtx, "skipping a message that is not a valid CloudEvent on the inventory topic",
			"topic", c.topic, "partition", msg.Partition, "offset", msg.Offset, "error", sanitizeErr(err))
		return nil
	}
	span.SetAttributes(attribute.String("messaging.message.id", env.ID()), attribute.String("cloudevents.event_type", env.Type()))

	var apply func(context.Context, ce.Event) error
	switch env.Type() {
	case cloudevents.TypeCountTaskRaised:
		apply = c.applyRaised
	case cloudevents.TypeCountTaskCompleted:
		apply = c.applyCompleted
	default:
		return nil
	}
	if err := c.applyWithRetry(msgCtx, env, apply); err != nil {
		recordSpanError(span, err)
		return withSpan(err, span)
	}
	return nil
}

// applyWithRetry runs apply with jittered exponential backoff; a payload that
// can never be applied is not retried.
func (c *CountConsumer) applyWithRetry(ctx context.Context, env ce.Event, apply func(context.Context, ce.Event) error) error {
	policy := backoff.NewExponentialBackOff(
		backoff.WithInitialInterval(retryInitialInterval),
		backoff.WithMaxInterval(retryMaxInterval),
	)
	bounded := backoff.WithContext(backoff.WithMaxRetries(policy, maxHandlerAttempts-1), ctx)
	return backoff.Retry(func() error {
		err := apply(ctx, env)
		if err != nil && isCountPoison(err) {
			return backoff.Permanent(err)
		}
		return err
	}, bounded)
}

func isCountPoison(err error) bool {
	return errors.Is(err, errBadCountPayload) ||
		errors.Is(err, workunit.ErrInvalidCountWork) ||
		errors.Is(err, usecases.ErrInvalidCountTask)
}

func (c *CountConsumer) applyRaised(ctx context.Context, env ce.Event) error {
	var data countTaskRaisedData
	if err := cloudevents.DataAs(env, &data); err != nil {
		return fmt.Errorf("%w: %w", errBadCountPayload, err)
	}
	outcome, err := c.raised.Execute(ctx, usecases.ApplyCountTaskRaisedRequest{
		EventId:    env.ID(),
		OccurredAt: env.Time(),
		TaskId:     data.CountTaskId,
		SiteCode:   data.SiteCode,
		Bin:        data.Bin,
		SKU:        data.SKU,
		Reason:     data.Reason,
		DueAt:      data.DueAt,
	})
	if err != nil {
		return err
	}
	c.logger.InfoContext(ctx, "CountTaskRaised handled",
		"event_id", sanitizeLog(env.ID()), "count_task_id", sanitizeLog(data.CountTaskId), "outcome", sanitizeLog(outcome.String()))
	return nil
}

func (c *CountConsumer) applyCompleted(ctx context.Context, env ce.Event) error {
	var data countTaskCompletedData
	if err := cloudevents.DataAs(env, &data); err != nil {
		return fmt.Errorf("%w: %w", errBadCountPayload, err)
	}
	outcome, err := c.completed.Execute(ctx, usecases.ApplyCountTaskCompletedRequest{
		EventId:    env.ID(),
		OccurredAt: env.Time(),
		TaskId:     data.CountTaskId,
	})
	if err != nil {
		return err
	}
	c.logger.InfoContext(ctx, "CountTaskCompleted handled",
		"event_id", sanitizeLog(env.ID()), "count_task_id", sanitizeLog(data.CountTaskId), "outcome", sanitizeLog(outcome.String()))
	return nil
}

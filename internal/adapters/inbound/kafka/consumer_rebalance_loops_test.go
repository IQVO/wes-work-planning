package kafka

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

// The single-topic consumers share the rebalance rule of Consumer.consumeLoop
// (see consumer_rebalance_test.go): RebalanceInProgress from a fetch or a
// commit is a pause, anything else still ends Run. Each consumer is driven
// through its real Run with a scripted reader and a message that is not a
// CloudEvent, which every one of them commits past without touching a store.

func (r *scriptedReader) Close() error { return nil }

// loopCase names a consumer and builds its Run over a reader.
type loopCase struct {
	name  string
	topic string
	build func(r messageReader) func(context.Context) error
}

func loopCases() []loopCase {
	quiet := slog.New(slog.DiscardHandler)
	return []loopCase{
		{"ProductClassificationConsumer", cloudevents.TopicProductMasterEvents, func(r messageReader) func(context.Context) error {
			return newProductClassificationConsumer(r, nil, quiet).Run
		}},
		{"PackLevelConsumer", cloudevents.TopicProductMasterEvents, func(r messageReader) func(context.Context) error {
			return newPackLevelConsumer(r, &fakeDLQ{}, cloudevents.TopicProductMasterEvents, nil, quiet).Run
		}},
		{"ReplenishmentConsumer", cloudevents.TopicPickFaceReplenishmentEvents, func(r messageReader) func(context.Context) error {
			return newReplenishmentConsumer(r, &fakeDLQ{}, cloudevents.TopicPickFaceReplenishmentEvents, nil, nil, quiet).Run
		}},
		{"CountConsumer", cloudevents.TopicInventoryEvents, func(r messageReader) func(context.Context) error {
			return newCountConsumer(r, &fakeDLQ{}, cloudevents.TopicInventoryEvents, nil, nil, quiet).Run
		}},
		{"AutomationCapacityConsumer", automationTestTopic, func(r messageReader) func(context.Context) error {
			return newAutomationCapacityConsumer(r, &fakeDLQ{}, automationTestTopic, nil, quiet).Run
		}},
	}
}

func (lc loopCase) skippable() kafkago.Message {
	return kafkago.Message{Topic: lc.topic, Value: []byte("not a cloud event")}
}

func TestRun_FetchRebalanceInProgressKeepsConsuming(t *testing.T) {
	for _, lc := range loopCases() {
		t.Run(lc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := &scriptedReader{
				fetches:          []fetchStep{{err: kafkago.RebalanceInProgress}, {msg: lc.skippable()}},
				stopAfterCommits: 1,
				cancel:           cancel,
			}
			if err := lc.build(r)(ctx); err != nil {
				t.Fatalf("Run returned %v; a rebalance during fetch must not end it", err)
			}
			if r.commits() != 1 {
				t.Fatalf("commits = %d, want the message after the rebalance committed once", r.commits())
			}
		})
	}
}

func TestRun_CommitRebalanceInProgressKeepsConsuming(t *testing.T) {
	for _, lc := range loopCases() {
		t.Run(lc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r := &scriptedReader{
				fetches:          []fetchStep{{msg: lc.skippable()}, {msg: lc.skippable()}},
				commitErrs:       []error{kafkago.RebalanceInProgress, nil},
				stopAfterCommits: 2,
				cancel:           cancel,
			}
			if err := lc.build(r)(ctx); err != nil {
				t.Fatalf("Run returned %v; a rebalance during commit must not end it", err)
			}
			if r.commits() != 2 {
				t.Fatalf("commits = %d, want the redelivered message committed again", r.commits())
			}
		})
	}
}

func TestRun_OtherErrorsStillEndTheLoop(t *testing.T) {
	for _, lc := range loopCases() {
		for _, tc := range []struct {
			name string
			r    *scriptedReader
			want error
		}{
			{"fetch on a closed reader", &scriptedReader{fetches: []fetchStep{{err: io.EOF}}}, io.EOF},
			{"fetch with another broker error", &scriptedReader{fetches: []fetchStep{{err: kafkago.NotCoordinatorForGroup}}}, kafkago.NotCoordinatorForGroup},
			{"commit on a closed reader", &scriptedReader{fetches: []fetchStep{{msg: lc.skippable()}}, commitErrs: []error{io.ErrClosedPipe}}, io.ErrClosedPipe},
			{"commit with another broker error", &scriptedReader{fetches: []fetchStep{{msg: lc.skippable()}}, commitErrs: []error{kafkago.IllegalGeneration}}, kafkago.IllegalGeneration},
		} {
			t.Run(lc.name+"/"+tc.name, func(t *testing.T) {
				if err := lc.build(tc.r)(context.Background()); !errors.Is(err, tc.want) {
					t.Fatalf("Run = %v, want %v", err, tc.want)
				}
			})
		}
	}
}

func TestRun_ContextCancelEndsTheLoop(t *testing.T) {
	for _, lc := range loopCases() {
		t.Run(lc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			r := &scriptedReader{fetches: []fetchStep{{err: kafkago.RebalanceInProgress}}}
			if err := lc.build(r)(ctx); err != nil {
				t.Fatalf("Run = %v after cancel, want nil", err)
			}
		})
	}
}

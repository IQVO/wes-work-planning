package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	ce "github.com/cloudevents/sdk-go/v2/event"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

// These tests pin how the consume loop treats a consumer-group rebalance.
// kafka-go surfaces RebalanceInProgress (error 27) to the caller of
// FetchMessage (after the group-join attempts are used up) and of
// CommitMessages (after its retries on the old generation); the group
// heals on its own, so the loop must carry on. A commit that failed
// leaves the message uncommitted, so it is redelivered and the processed
// mark absorbs the replay. Every other error must still end the loop.

// fetchStep is one scripted FetchMessage result.
type fetchStep struct {
	msg kafkago.Message
	err error
}

// scriptedReader replays fetch steps and commit results in order. Once
// the fetch script is spent FetchMessage blocks until ctx ends, like a
// reader waiting for the next record. It cancels the loop's ctx after
// stopAfterCommits commit calls, so a test ends without any waiting.
type scriptedReader struct {
	mu               sync.Mutex
	fetches          []fetchStep
	commitErrs       []error
	stopAfterCommits int
	cancel           context.CancelFunc
	commitCalls      int
}

func (r *scriptedReader) FetchMessage(ctx context.Context) (kafkago.Message, error) {
	r.mu.Lock()
	if len(r.fetches) > 0 {
		step := r.fetches[0]
		r.fetches = r.fetches[1:]
		r.mu.Unlock()
		return step.msg, step.err
	}
	r.mu.Unlock()
	<-ctx.Done()
	return kafkago.Message{}, ctx.Err()
}

func (r *scriptedReader) CommitMessages(context.Context, ...kafkago.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var err error
	if r.commitCalls < len(r.commitErrs) {
		err = r.commitErrs[r.commitCalls]
	}
	r.commitCalls++
	if r.stopAfterCommits > 0 && r.commitCalls >= r.stopAfterCommits {
		r.cancel()
	}
	return err
}

func (r *scriptedReader) Config() kafkago.ReaderConfig {
	return kafkago.ReaderConfig{Topic: cloudevents.TopicFulfillmentEvents}
}

func (r *scriptedReader) commits() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.commitCalls
}

// rebalanceFixture runs consumeLoop against a scriptedReader and counts
// how many events the handler saw.
type rebalanceFixture struct {
	consumer *Consumer
	logs     *bytes.Buffer
	handled  int
}

func newRebalanceFixture() *rebalanceFixture {
	logs := &bytes.Buffer{}
	return &rebalanceFixture{
		consumer: &Consumer{logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))},
		logs:     logs,
	}
}

func (f *rebalanceFixture) handle(context.Context, ce.Event) error {
	f.handled++
	return nil
}

func (f *rebalanceFixture) run(ctx context.Context, r *scriptedReader) error {
	return f.consumer.consumeLoop(ctx, r, f.handle)
}

func rebalanceMessage(t *testing.T) kafkago.Message {
	t.Helper()
	return wireMessage(t, testEvent(t, "evt-rebalance-1", cloudevents.TypeTaskCompleted,
		"/warehouse/fulfillment-execution", "task-9", map[string]string{"task_id": "task-9"}))
}

// A rebalance error from the fetch is not fatal: the loop goes on and
// consumes the message that follows.
func TestConsumeLoop_FetchRebalanceInProgressKeepsConsuming(t *testing.T) {
	f := newRebalanceFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &scriptedReader{
		fetches: []fetchStep{
			{err: kafkago.RebalanceInProgress},
			{msg: rebalanceMessage(t)},
		},
		stopAfterCommits: 1,
		cancel:           cancel,
	}

	if err := f.run(ctx, r); err != nil {
		t.Fatalf("consumeLoop returned %v; a rebalance during fetch must not end it", err)
	}
	if f.handled != 1 || r.commits() != 1 {
		t.Fatalf("handled=%d commits=%d, want the message after the rebalance handled and committed once", f.handled, r.commits())
	}
}

// A rebalance error from the commit leaves the message uncommitted and the
// loop running: the message is redelivered and handled again, the second
// commit lands.
func TestConsumeLoop_CommitRebalanceInProgressKeepsConsuming(t *testing.T) {
	f := newRebalanceFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	msg := rebalanceMessage(t)
	r := &scriptedReader{
		fetches:          []fetchStep{{msg: msg}, {msg: msg}},
		commitErrs:       []error{kafkago.RebalanceInProgress, nil},
		stopAfterCommits: 2,
		cancel:           cancel,
	}

	if err := f.run(ctx, r); err != nil {
		t.Fatalf("consumeLoop returned %v; a rebalance during commit must not end it", err)
	}
	if f.handled != 2 || r.commits() != 2 {
		t.Fatalf("handled=%d commits=%d, want the redelivered message handled and committed again", f.handled, r.commits())
	}
}

// The library's typed error still matches when a layer wraps it.
func TestConsumeLoop_WrappedRebalanceInProgressKeepsConsuming(t *testing.T) {
	f := newRebalanceFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	wrapped := fmt.Errorf("fetching: %w", kafkago.RebalanceInProgress)
	r := &scriptedReader{
		fetches:          []fetchStep{{err: wrapped}, {msg: rebalanceMessage(t)}},
		commitErrs:       []error{fmt.Errorf("committing: %w", kafkago.RebalanceInProgress)},
		stopAfterCommits: 1,
		cancel:           cancel,
	}

	if err := f.run(ctx, r); err != nil {
		t.Fatalf("consumeLoop returned %v for a wrapped rebalance error", err)
	}
}

// The warning carries the topic and the operation, never the event id or
// any payload.
func TestConsumeLoop_RebalanceWarningCarriesNoMessageData(t *testing.T) {
	f := newRebalanceFixture()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &scriptedReader{
		fetches:          []fetchStep{{err: kafkago.RebalanceInProgress}, {msg: rebalanceMessage(t)}},
		commitErrs:       []error{kafkago.RebalanceInProgress},
		stopAfterCommits: 1,
		cancel:           cancel,
	}
	if err := f.run(ctx, r); err != nil {
		t.Fatalf("consumeLoop: %v", err)
	}

	out := f.logs.String()
	for _, want := range []string{"level=WARN", "rebalanc", "operation=fetch", "operation=commit", "topic=" + cloudevents.TopicFulfillmentEvents} {
		if !strings.Contains(out, want) {
			t.Errorf("log lacks %q:\n%s", want, out)
		}
	}
	for _, leak := range []string{"evt-rebalance-1", "task-9", "offset"} {
		if strings.Contains(out, leak) {
			t.Errorf("log leaks %q:\n%s", leak, out)
		}
	}
}

// Anything that is not a rebalance still ends the loop with that error, so
// the process keeps its stop-and-restart behaviour for real failures.
func TestConsumeLoop_OtherErrorsStillEndTheLoop(t *testing.T) {
	cases := []struct {
		name string
		r    func() *scriptedReader
		want error
	}{
		{"fetch on a closed reader", func() *scriptedReader {
			return &scriptedReader{fetches: []fetchStep{{err: io.EOF}}}
		}, io.EOF},
		{"fetch with another broker error", func() *scriptedReader {
			return &scriptedReader{fetches: []fetchStep{{err: kafkago.NotCoordinatorForGroup}}}
		}, kafkago.NotCoordinatorForGroup},
		{"commit on a closed reader", func() *scriptedReader {
			return &scriptedReader{fetches: []fetchStep{{msg: rebalanceMessage(t)}}, commitErrs: []error{io.ErrClosedPipe}}
		}, io.ErrClosedPipe},
		{"commit with another broker error", func() *scriptedReader {
			return &scriptedReader{fetches: []fetchStep{{msg: rebalanceMessage(t)}}, commitErrs: []error{kafkago.IllegalGeneration}}
		}, kafkago.IllegalGeneration},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRebalanceFixture()
			err := f.run(context.Background(), tc.r())
			if !errors.Is(err, tc.want) {
				t.Fatalf("consumeLoop = %v, want %v", err, tc.want)
			}
		})
	}
}

// A stop requested through ctx ends the loop cleanly, whether it lands
// while fetching or while a rebalance error is being absorbed.
func TestConsumeLoop_ContextCancelEndsTheLoop(t *testing.T) {
	f := newRebalanceFixture()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r := &scriptedReader{fetches: []fetchStep{{err: kafkago.RebalanceInProgress}}}

	if err := f.run(ctx, r); err != nil {
		t.Fatalf("consumeLoop = %v after cancel, want nil", err)
	}
}

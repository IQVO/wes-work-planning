package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	kafkago "github.com/segmentio/kafka-go"
)

// runSettleLoop is the Run of the single-topic consumers that settle each
// message (handle it or dead-letter it) and commit it afterwards: fetch,
// settle, commit, until ctx is cancelled (nil) or something fatal happens.
// name prefixes the returned errors ("count consumer").
//
//   - A failed settle ends the loop with its error; once ctx is cancelled it
//     ends it cleanly instead, because nothing was committed, so the message
//     is redelivered on the next start and the use case's processed-event
//     claim absorbs the replay.
//   - A fetch or commit that fails because the group is rebalancing is ridden
//     out (rideOutRebalance); any other fetch or commit error is fatal.
func runSettleLoop(ctx context.Context, reader messageReader, logger *slog.Logger, topic, name string, settle func(context.Context, kafkago.Message) error) error {
	l := settleLoop{reader: reader, logger: logger, topic: topic, name: name, settle: settle}
	for {
		if stop, err := l.step(ctx); stop {
			return err
		}
	}
}

type settleLoop struct {
	reader messageReader
	logger *slog.Logger
	topic  string
	name   string
	settle func(context.Context, kafkago.Message) error
}

// step fetches, settles and commits one message. stop reports that the loop
// ends, with err (nil for a clean stop).
func (l settleLoop) step(ctx context.Context) (stop bool, err error) {
	msg, err := l.reader.FetchMessage(ctx)
	switch {
	case err == nil:
	case ctx.Err() != nil || errors.Is(err, context.Canceled):
		return true, nil
	case rideOutRebalance(ctx, l.logger, l.topic, opFetch, err):
		return false, nil
	default:
		return true, fmt.Errorf("%s: fetch: %w", l.name, err)
	}
	if err := l.settle(ctx, msg); err != nil {
		if ctx.Err() != nil {
			return true, nil
		}
		return true, err
	}
	err = l.reader.CommitMessages(ctx, msg)
	switch {
	case err == nil:
		return false, nil
	case ctx.Err() != nil:
		return true, nil
	case rideOutRebalance(ctx, l.logger, l.topic, opCommit, err):
		return false, nil
	default:
		return true, fmt.Errorf("%s: commit: %w", l.name, err)
	}
}

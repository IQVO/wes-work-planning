package kafka

import (
	"context"
	"errors"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"
)

// isRebalanceInProgress reports whether err is the broker telling the member
// that its consumer group is rebalancing (error 27). kafka-go hands it to the
// caller of FetchMessage once the group-join attempts are used up, and to the
// caller of CommitMessages once its retries on the old generation fail; the
// reader keeps rejoining the group on its own, so the error is a pause, not a
// reason to stop consuming.
func isRebalanceInProgress(err error) bool {
	return errors.Is(err, kafkago.RebalanceInProgress)
}

// logRebalance records a rebalance the loop rode out. It names the topic and
// the failed operation only: no message id, offset or payload.
func (c *Consumer) logRebalance(ctx context.Context, topic, operation string, err error) {
	c.logWarn(ctx, "consumer group is rebalancing, carrying on",
		"topic", topic, "operation", operation, "error", errdesc.Safe(err))
}

// logWarn is logError at WARN: for a failure the consumer recovers from.
func (c *Consumer) logWarn(ctx context.Context, msg string, args ...any) {
	if c.logger != nil {
		c.logger.WarnContext(ctx, msg, sanitizeArgs(args)...)
	}
}

package kafka

import (
	"context"
	"errors"
	"log/slog"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"
)

// Operations a consume loop reports to rideOutRebalance.
const (
	opFetch  = "fetch"
	opCommit = "commit"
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

// rideOutRebalance is what every consume loop asks about a failed fetch or
// commit: it reports whether err is a group rebalance the loop carries on
// through (true), after one WARN naming only the topic and the operation (no
// message id, offset or payload). For any other error it returns false and
// logs nothing, and the loop ends exactly as it did before. A failed commit
// leaves its message uncommitted, so it is redelivered and the processed mark
// absorbs the replay. A nil logger is silent.
func rideOutRebalance(ctx context.Context, logger *slog.Logger, topic, operation string, err error) bool {
	if !isRebalanceInProgress(err) {
		return false
	}
	if logger != nil {
		logger.WarnContext(ctx, "consumer group is rebalancing, carrying on",
			"topic", topic, "operation", operation, "error", errdesc.Safe(err))
	}
	return true
}

package kafka

import (
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// Payload values quoted by our own errors or by Postgres never reach a log, a
// span or x-dlq-error.
func TestDeadLetterAndLogTextCarryNoValues(t *testing.T) {
	for name, cause := range map[string]error{
		"domain":   fmt.Errorf("apply: %w: %q", workunit.ErrUnknownReplenishmentPriority, "s3cret"),
		"pack":     fmt.Errorf("%w: gtin %q is not 14 digits", errBadPackLevelPayload, `s3"cret`),
		"postgres": fmt.Errorf("save: %w", &pgconn.PgError{Code: "22P02", Message: `bad input "s3cret"`}),
	} {
		if got := sanitizeErr(cause); strings.Contains(got, "cret") {
			t.Errorf("%s: %q", name, got)
		}
		for _, h := range deadLetterMessage("t", kafkago.Message{}, cause).Headers {
			if strings.Contains(string(h.Value), "cret") {
				t.Errorf("%s: header %s = %q", name, h.Key, h.Value)
			}
		}
	}
}

package kafka

import (
	"errors"
	"log/slog"
	"reflect"
	"regexp"
	"strings"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// Event-derived values (CloudEvent ids, types, subjects, payload fields, decode
// and use-case errors) are external input: strip CR and LF before they reach a
// log attribute so a crafted event cannot forge a log line.

// sanitizeLog strips CR and LF from s before it is logged.
func sanitizeLog(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "\r", ""), "\n", "")
}

// sanitizeErr is the text of an error for a log line, a span or the x-dlq-error
// header ("" for a nil error). A Postgres error message can quote a column
// value, so only its SQLSTATE is reported; errors built around a payload value
// keep their wording with the quoted value redacted.
func sanitizeErr(err error) string {
	if err == nil {
		return ""
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "postgres error SQLSTATE " + sanitizeLog(pgErr.Code)
	}
	msg := err.Error()
	for _, sentinel := range valueQuoting {
		if errors.Is(err, sentinel) {
			return sanitizeLog(quoted.ReplaceAllString(msg, `"redacted"`))
		}
	}
	return sanitizeLog(errdesc.Safe(err))
}

var quoted = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)

// valueQuoting are the errors whose text quotes a value taken from the message.
var valueQuoting = []error{
	errBadPackLevelPayload,
	automation.ErrUnknownKind, automation.ErrUnknownStatus,
	workunit.ErrUnknownReplenishmentPriority, workunit.ErrInvalidReplenishmentMove,
	workunit.ErrUnknownRelocationKind, workunit.ErrInvalidRelocationMove,
	workunit.ErrUnknownPickUnit, workunit.ErrInvalidPickPlan, workunit.ErrInvalidCaseBreak,
}

// sanitizeArgs returns slog key/value args with every string-kinded value, every
// string attr and every error passed through sanitizeLog.
func sanitizeArgs(args []any) []any {
	out := make([]any, len(args))
	for i, a := range args {
		switch v := a.(type) {
		case error:
			out[i] = sanitizeErr(v)
		case slog.Attr:
			if v.Value.Kind() == slog.KindString {
				v = slog.String(v.Key, sanitizeLog(v.Value.String()))
			}
			out[i] = v
		default:
			if rv := reflect.ValueOf(a); rv.Kind() == reflect.String {
				out[i] = sanitizeLog(rv.String())
			} else {
				out[i] = a
			}
		}
	}
	return out
}

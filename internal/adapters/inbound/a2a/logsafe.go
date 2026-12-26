package a2a

import (
	"errors"
	"strings"

	"github.com/claudioed/wes-work-planning/internal/application/errdesc"

	"github.com/jackc/pgx/v5/pgconn"
)

// logReplacer strips CR and LF from a request-derived value (an error's text,
// the method, a client-chosen id) before it is logged, so the value cannot
// start a forged log line (CWE-117, CodeQL go/log-injection).
var logReplacer = strings.NewReplacer("\r", "", "\n", "")

// loggable is the log text of an error. A Postgres error message can quote a
// column value, so only its SQLSTATE is reported.
func loggable(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return "postgres error SQLSTATE " + logReplacer.Replace(pgErr.Code)
	}
	return logReplacer.Replace(errdesc.Safe(err))
}

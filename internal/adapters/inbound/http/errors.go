package http

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/claudioed/wes-work-planning/internal/adapters/inbound/http/page"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
	"github.com/claudioed/wes-work-planning/internal/domain/pickload"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// titleInternalError is the RFC 7807 title for unclassified internal errors.
const titleInternalError = "Internal server error"

// errMalformedBody is a sentinel wrapped around request-body decode failures
// (invalid JSON) so statusFor routes them to 400 instead of falling through
// to the default 500 case — malformed input is a client error, never a
// server error.
var errMalformedBody = errors.New("malformed request body")

// errMissingReference is a sentinel wrapped around a missing/empty
// `reference` query parameter on GET /work-units, mapped to 400 the same
// way errMalformedBody routes decode failures.
var errMissingReference = errors.New("reference query parameter is required")

// errIdempotencyKeyRequired / errIdempotencyKeyReused are raised by
// RequireIdempotencyKey (ADR-0022) and routed through the same
// statusFor/problemFor catalogue as every other problem type (ADR-0005):
// 400 idempotency-key-required / idempotency-key-invalid and 409 idempotency-key-reused. The middleware
// wraps them with the occurrence-level `detail` text.
var (
	errIdempotencyKeyRequired = errors.New("idempotency key required")
	errIdempotencyKeyInvalid  = errors.New("idempotency key invalid")
	errIdempotencyKeyReused   = errors.New("idempotency key reused")
	errUnknownQueryParameter  = errors.New("unknown query parameter")
)

// statusFor maps a domain/application error to an HTTP status code.
func statusFor(err error) int {
	switch {
	case errors.Is(err, errMalformedBody), errors.Is(err, errMissingReference), errors.Is(err, errIdempotencyKeyRequired),
		errors.Is(err, errIdempotencyKeyInvalid), errors.Is(err, errUnknownQueryParameter),
		errors.Is(err, page.ErrInvalidLimit), errors.Is(err, page.ErrInvalidCursor):
		return http.StatusBadRequest
	case errors.Is(err, errIdempotencyKeyReused):
		return http.StatusConflict
	case errors.Is(err, pickload.ErrNoActiveCaseLevel),
		errors.Is(err, pickload.ErrNotCaseMultiple):
		return http.StatusUnprocessableEntity
	case errors.Is(err, ports.ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, release.ErrWIPLimitReached),
		errors.Is(err, release.ErrAutomationHeld),
		errors.Is(err, ports.ErrConcurrentModification),
		errors.Is(err, release.ErrAlreadyReleased),
		errors.Is(err, release.ErrDuplicateEntry),
		errors.Is(err, release.ErrEmptyPool),
		errors.Is(err, workunit.ErrAlreadyReleased),
		errors.Is(err, workunit.ErrAlreadyCompleted),
		errors.Is(err, workunit.ErrNotReleased),
		errors.Is(err, workunit.ErrCancelled):
		return http.StatusConflict
	case errors.Is(err, shared.ErrInvalidQuantity),
		errors.Is(err, shared.ErrInvalidPathId),
		errors.Is(err, pathcatalog.ErrUnknownPath),
		errors.Is(err, workunit.ErrEmptyId),
		errors.Is(err, workunit.ErrEmptyReference),
		errors.Is(err, workunit.ErrInvalidLineNo),
		errors.Is(err, workunit.ErrUnknownPickUnit),
		errors.Is(err, workunit.ErrInvalidPickPlan),
		errors.Is(err, workunit.ErrInvalidCaseBreak),
		errors.Is(err, pickload.ErrInvalidQuantity),
		errors.Is(err, release.ErrInvalidWIPLimit),
		errors.Is(err, release.ErrInvalidAutomationBinding),
		errors.Is(err, release.ErrUnknownFeedMode),
		errors.Is(err, release.ErrUnknownEntry):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

// problemBaseURI is the type-URI namespace for this service's RFC 7807
// problem categories. It does not need to resolve — it's an identifier, not
// a fetchable page — but is namespaced per-service so type URIs never
// collide across the warehouse-systems services.
const problemBaseURI = "https://errors.wes-work-planning.warehouse-systems.dev/"

// problemCategory pairs one sentinel error with the RFC 7807 type-URI
// slug, human title and REPLAY CLASS problemFor answers for it. The
// catalog is walked in order and the first errors.Is match wins, so the
// entry order below IS the matching order — keep it stable when appending.
// The class (ADR 0050, replay_class.go) says what the Idempotency-Key
// middleware does with the answer when the request is retried under the
// same key: FINAL stored, OUTCOME stored with its writes, RETRYABLE
// released. A slug shared by several errors has ONE class.
type problemCategory struct {
	err   error
	slug  string
	title string
	class replayClass
}

// problemCatalog lists every error category problemFor recognizes.
// Categories mirror statusFor's grouping exactly — every sentinel error
// statusFor recognizes has a corresponding entry here, each with its
// replay class (ADR 0050).
var problemCatalog = []problemCategory{
	{errMalformedBody, "malformed-request-body", "Malformed request body", classFinal},
	{errMissingReference, "reference-required", "Reference query parameter is required", classFinal},
	{errIdempotencyKeyRequired, "idempotency-key-required", "Idempotency-Key header is required", classFinal},
	{errIdempotencyKeyInvalid, "idempotency-key-invalid", "Idempotency-Key header is invalid", classFinal},
	{errUnknownQueryParameter, "unknown-query-parameter", "Unknown query parameter", classFinal},
	{page.ErrInvalidLimit, "invalid-limit", "Invalid limit", classFinal},
	{page.ErrInvalidCursor, "invalid-cursor", "Invalid cursor", classFinal},
	{errIdempotencyKeyReused, "idempotency-key-reused", "Idempotency-Key was already used with a different request", classFinal},
	{ports.ErrNotFound, "not-found", "Resource not found", classRetryable},
	{ports.ErrConcurrentModification, "concurrent-modification", "The work pool was modified concurrently; retry the request", classRetryable},
	{release.ErrWIPLimitReached, "wip-limit-reached", "Release-fed pool WIP limit reached", classRetryable},
	{release.ErrAutomationHeld, "automation-capacity-held", "Pool held by its automation subsystem", classRetryable},
	{release.ErrAlreadyReleased, "work-pool-entry-already-released", "Work pool entry already released", classFinal},
	{release.ErrDuplicateEntry, "work-unit-already-enqueued", "Work unit already enqueued in this pool", classFinal},
	{release.ErrEmptyPool, "work-pool-empty", "Work pool is empty", classRetryable},
	{workunit.ErrAlreadyReleased, "work-unit-already-released", "Work unit already released", classFinal},
	{workunit.ErrAlreadyCompleted, "work-unit-already-completed", "Work unit already completed", classFinal},
	{workunit.ErrNotReleased, "work-unit-not-released", "Work unit not released", classRetryable},
	{workunit.ErrCancelled, "work-unit-cancelled", "Work unit cancelled", classFinal},
	{shared.ErrInvalidQuantity, "invalid-quantity", "Invalid quantity", classFinal},
	{shared.ErrInvalidPathId, "invalid-path-id", "Invalid path id", classFinal},
	{pathcatalog.ErrUnknownPath, "unknown-path-id", "Unrecognized process-path id", classRetryable},
	{workunit.ErrEmptyId, "work-unit-id-required", "Work unit id is required", classFinal},
	{workunit.ErrEmptyReference, "work-unit-reference-required", "Work unit reference is required", classFinal},
	{workunit.ErrInvalidLineNo, "invalid-line-no", "Invalid line number", classFinal},
	{workunit.ErrUnknownPickUnit, "unknown-pick-unit", "Unknown pick unit", classFinal},
	{workunit.ErrInvalidPickPlan, "invalid-pick-plan", "Invalid pick plan", classFinal},
	{workunit.ErrInvalidCaseBreak, "invalid-case-break", "Invalid case break", classFinal},
	{pickload.ErrInvalidQuantity, "invalid-pick-quantity", "Invalid pick quantity", classFinal},
	{pickload.ErrNoActiveCaseLevel, "no-active-case-level", "The SKU has no active CASE pack level", classRetryable},
	{pickload.ErrNotCaseMultiple, "quantity-not-case-multiple", "Quantity is not a whole number of cases", classRetryable},
	{release.ErrUnknownEntry, "work-pool-entry-not-found", "Work unit not found in this pool", classRetryable},
	{release.ErrInvalidWIPLimit, "invalid-wip-limit", "Invalid WIP limit", classFinal},
	{release.ErrInvalidAutomationBinding, "invalid-automation-binding", "Invalid automation binding", classFinal},
	{release.ErrUnknownFeedMode, "unknown-feed-mode", "Unknown work pool feed mode", classFinal},
}

// problemFor returns the RFC 7807 (type, title) pair for a category of
// error: the first problemCatalog sentinel err matches (errors.Is), or the
// catch-all internal-error category.
func problemFor(err error) (typeURI, title string) {
	for _, category := range problemCatalog {
		if errors.Is(err, category.err) {
			return problemBaseURI + category.slug, category.title
		}
	}
	return problemBaseURI + "internal-error", titleInternalError
}

// writeError writes a domain/application error as an RFC 7807
// (https://www.rfc-editor.org/rfc/rfc7807) application/problem+json body.
// statusFor's mapping is unchanged; this only shapes what gets written.
// When the writer is the idempotency middleware's capture, the answer is
// also marked with the replay class its catalogue entry declares (ADR 0050)
// — the middleware reads the mark, not a slug list of its own.
func writeError(w http.ResponseWriter, r *http.Request, err error) {
	status := statusFor(err)
	typeURI, title := problemFor(err)
	markReplayClass(w, classFor(err))
	writeProblem(w, status, problemDetails{
		Type:     typeURI,
		Title:    title,
		Status:   status,
		Detail:   err.Error(),
		Instance: r.URL.Path,
	})
}

func writeProblem(w http.ResponseWriter, status int, body problemDetails) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

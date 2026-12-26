package kafka

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/trace"
)

// tracedError remembers the consumer span a handling error happened in, so the
// log line and dead-letter publish made after that span ended still carry its
// trace_id.
type tracedError struct {
	error
	sc trace.SpanContext
}

func (e tracedError) Unwrap() error { return e.error }

func withSpan(err error, span trace.Span) error {
	return tracedError{error: err, sc: span.SpanContext()}
}

// spanContextOf returns ctx carrying the span context err was raised in.
func spanContextOf(ctx context.Context, err error) context.Context {
	var traced tracedError
	if errors.As(err, &traced) && traced.sc.IsValid() {
		return trace.ContextWithSpanContext(ctx, traced.sc)
	}
	return ctx
}

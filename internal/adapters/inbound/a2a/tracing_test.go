package a2a

import (
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// A client-chosen skill id or argument never reaches a span name or status.
func TestSkillSpansAreBounded(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	h := newHarness(t)
	run(t, h, ec(skillPart("client-chosen-name", "pick-a")))
	run(t, h, ec(skillPart(skillFlowStatus, "no-such-path")))

	spans := rec.Ended()
	if len(spans) != 2 || spans[0].Name() != "a2a.skill unknown" || spans[1].Name() != "a2a.skill "+skillFlowStatus {
		t.Fatalf("spans = %v", spans)
	}
	if got := spans[1].Status().Description; got != "No work pool for that process path" {
		t.Fatalf("status = %q, want the problem title", got)
	}
}

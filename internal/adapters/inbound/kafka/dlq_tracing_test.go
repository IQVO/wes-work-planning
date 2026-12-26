package kafka

import (
	"context"
	"errors"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

type capturingDLQ struct{ msgs []kafkago.Message }

func (w *capturingDLQ) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	w.msgs = append(w.msgs, msgs...)
	return nil
}

func TestWriteDLQStartsAProducerSpanChildOfTheFailedConsume(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})

	_, consume := tp.Tracer("t").Start(context.Background(), "consume")
	err := withSpan(errors.New("boom"), consume)
	consume.End()

	const source = "00-11111111111111111111111111111111-2222222222222222-01"
	original := []kafkago.Header{
		{Key: "traceparent", Value: []byte(source)},
		{Key: hdrDLQSourceTopic, Value: []byte("t")},
	}
	w := &capturingDLQ{}
	if werr := writeDLQ(spanContextOf(context.Background(), err), w, kafkago.Message{Headers: original}); werr != nil {
		t.Fatal(werr)
	}

	spans := rec.Ended()
	publish := spans[len(spans)-1]
	if publish.Name() != "kafka.publish t.dlq" || publish.Parent().SpanID() != consume.SpanContext().SpanID() {
		t.Fatalf("span %q parent %s", publish.Name(), publish.Parent().SpanID())
	}
	sc := publish.SpanContext()
	want := "00-" + sc.TraceID().String() + "-" + sc.SpanID().String() + "-01"
	if got := string(w.msgs[0].Headers[0].Value); got != want {
		t.Fatalf("traceparent = %s, want %s", got, want)
	}
	if string(original[0].Value) != source {
		t.Fatal("source headers were modified")
	}
}

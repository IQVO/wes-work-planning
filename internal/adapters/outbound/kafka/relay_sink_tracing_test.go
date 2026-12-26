package kafka_test

import (
	"context"
	"errors"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	outboundkafka "github.com/claudioed/wes-work-planning/internal/adapters/outbound/kafka"
)

type sinkWriter struct {
	msgs []kafkago.Message
	err  error
}

func (w *sinkWriter) WriteMessages(_ context.Context, msgs ...kafkago.Message) error {
	w.msgs = append(w.msgs, msgs...)
	return w.err
}

func (w *sinkWriter) Close() error { return nil }

func TestRelaySinkPublishSpanContinuesTheStoredTrace(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})

	const stored = "00-11111111111111111111111111111111-2222222222222222-01"
	headers := []kafkago.Header{{Key: "traceparent", Value: []byte(stored)}}
	w := &sinkWriter{err: errors.New("broker down")}
	err := outboundkafka.NewRelaySinkWithWriter(w).Send(context.Background(),
		outboundkafka.Encoded{Topic: "t", Headers: headers})
	if err == nil {
		t.Fatal("want the write error")
	}

	span := rec.Ended()[0]
	if span.Name() != "kafka.publish t" || span.Parent().SpanID().String() != "2222222222222222" || span.Status().Code != codes.Error {
		t.Fatalf("span %q parent %s status %v", span.Name(), span.Parent().SpanID(), span.Status())
	}
	want := "00-11111111111111111111111111111111-" + span.SpanContext().SpanID().String() + "-01"
	if got := string(w.msgs[0].Headers[0].Value); got != want {
		t.Fatalf("traceparent = %s, want %s", got, want)
	}
	if string(headers[0].Value) != stored {
		t.Fatal("stored headers were modified")
	}
}

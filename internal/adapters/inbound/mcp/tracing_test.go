package mcp_test

import (
	"context"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

// One span per tool call, bounded names, no client text in the status; calls
// the SDK refuses are covered too.
func TestToolCallSpans(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	url, path := newServerWithPath(t)
	session := connect(t, url)
	call := func(name string, args map[string]any) {
		// An unknown tool is a protocol error; the span is what matters.
		_, _ = session.CallTool(context.Background(), &sdk.CallToolParams{Name: name, Arguments: args})
	}

	tools, err := session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range tools.Tools {
		rec.Reset()
		call(tool.Name, map[string]any{"pathId": path})
		if spans := rec.Ended(); len(spans) != 1 || spans[0].Name() != "mcp.tool "+tool.Name {
			t.Fatalf("%s: spans = %v", tool.Name, spans)
		}
	}

	for name, args := range map[string]map[string]any{
		"mcp.tool unknown":               {"pathId": path},
		"mcp.tool get_backlog_telemetry": {"nope": "secret"},
	} {
		rec.Reset()
		tool := "get_backlog_telemetry"
		if name == "mcp.tool unknown" {
			tool = "client-chosen-name"
		}
		call(tool, args)
		spans := rec.Ended()
		if len(spans) != 1 || spans[0].Name() != name {
			t.Fatalf("spans = %v, want %s", spans, name)
		}
		if status := spans[0].Status(); status.Code != codes.Error || status.Description != "tool call failed" {
			t.Fatalf("status = %+v", status)
		}
	}
}

package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// toolNames bounds the span names: the client chooses the name it calls.
var toolNames = map[string]bool{
	"get_backlog_telemetry":         true,
	"get_rebalance_recommendation":  true,
	"get_release_throughput_report": true,
	"peek_backlog_telemetry":        true,
	"peek_rebalance_recommendation": true,
	"release_next_work":             true,
}

// toolSpans opens one span per tools/call, including calls the SDK refuses
// before any handler runs (unknown tool, schema violation). A failed call is
// marked with a fixed description: error texts quote client arguments.
func toolSpans(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		name := "unknown"
		if p, ok := req.GetParams().(*mcp.CallToolParamsRaw); ok && toolNames[p.Name] {
			name = p.Name
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name,
			trace.WithAttributes(attribute.String("mcp.tool.name", name)))
		defer span.End()

		res, err := next(ctx, method, req)
		failed := err != nil
		if call, ok := res.(*mcp.CallToolResult); ok && call != nil && call.IsError {
			failed = true
		}
		if failed {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return res, err
	}
}

package mcp

import (
	"context"
	"encoding/json"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// readBacklogResource reads telemetry://{pathId}/backlog from the real server
// over an in-process transport, exactly as an MCP client would.
func readBacklogResource(t *testing.T, deps Deps, uri string) (*sdk.ReadResourceResult, error) {
	t.Helper()
	server := NewServer(deps)
	client := sdk.NewClient(&sdk.Implementation{Name: "resource-test", Version: "0"}, nil)
	ct, st := sdk.NewInMemoryTransports()
	ctx := context.Background()
	ss, err := server.Connect(ctx, st, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs.ReadResource(ctx, &sdk.ReadResourceParams{URI: uri})
}

// TestBacklogResource_PublishesNothing proves the telemetry://{pathId}/backlog
// resource is a pure read (CQS, ADR-0056): on a flow-fed pool over its alarm
// threshold — where SampleBacklog publishes BacklogThresholdBreached — reading
// the resource answers the same telemetry and records zero events.
func TestBacklogResource_PublishesNothing(t *testing.T) {
	h := newHarness(t)
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: base}
	h.deps.SampleBacklog = usecases.NewSampleBacklog(h.pools, publisher, clock)
	h.deps.RebalanceDecision = usecases.NewRebalanceDecision(h.pools, publisher, clock)
	h.seedFlowFedPool(t, "pack-a", 5, 2) // over alarm: the command would publish

	res, err := readBacklogResource(t, h.deps, "telemetry://pack-a/backlog")
	if err != nil {
		t.Fatalf("read resource: %v", err)
	}
	if len(res.Contents) != 1 {
		t.Fatalf("resource contents = %d, want 1", len(res.Contents))
	}
	var got backlogTelemetry
	if err := json.Unmarshal([]byte(res.Contents[0].Text), &got); err != nil {
		t.Fatalf("decode resource body: %v", err)
	}
	if got.PathId != "pack-a" || got.BacklogDepth != 5 || got.Mode != "FlowFed" || !got.OverAlarmThreshold {
		t.Fatalf("resource body = %+v, want pack-a FlowFed depth 5 over alarm", got)
	}
	if n := len(publisher.Events()); n != 0 {
		t.Fatalf("reading the backlog resource published %d events, want 0", n)
	}
}

// TestBacklogResource_RejectsUnknownPath pins the not-found path of the
// query behind the resource.
func TestBacklogResource_RejectsUnknownPath(t *testing.T) {
	h := newHarness(t)
	if _, err := readBacklogResource(t, h.deps, "telemetry://no-such-path/backlog"); err == nil {
		t.Fatal("reading an unknown path must fail")
	}
}

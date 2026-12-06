package mcp

import (
	"context"
	"strings"
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// queryTools are the side-effect-free query halves of the two event-raising
// tools (ADR-0055, command-query separation): the same read model, but the
// use case behind them holds no publisher, so they can be called by a
// read-only agent (the warehouse-ops-agent reasoner) without triggering
// BacklogThresholdBreached / PathThrottled / LaborReassignmentFlagged.
var queryTools = map[string]string{
	"peek_backlog_telemetry":        "get_backlog_telemetry",
	"peek_rebalance_recommendation": "get_rebalance_recommendation",
}

// TestTools_QueryToolsAreReadOnlyAndIdempotent pins the annotations of the
// query halves: read-only, not destructive, idempotent, and a description
// that says no event is published and names the L3 tool that does.
func TestTools_QueryToolsAreReadOnlyAndIdempotent(t *testing.T) {
	seen := map[string]bool{}
	for _, tool := range governanceTools(t) {
		command, ok := queryTools[tool.Name]
		if !ok {
			continue
		}
		seen[tool.Name] = true
		a := tool.Annotations
		if a == nil || !a.ReadOnlyHint || !a.IdempotentHint {
			t.Errorf("query tool %q must be readOnlyHint=true and idempotentHint=true, got %+v", tool.Name, a)
		}
		if a != nil && a.DestructiveHint != nil && *a.DestructiveHint {
			t.Errorf("query tool %q must not be destructive", tool.Name)
		}
		if !strings.Contains(tool.Description, "publishes no event") || !strings.Contains(tool.Description, command) {
			t.Errorf("query tool %q description must say it publishes no event and name %s: %q", tool.Name, command, tool.Description)
		}
	}
	for name := range queryTools {
		if !seen[name] {
			t.Errorf("query tool %q is not advertised", name)
		}
	}
}

// TestQueryTools_PublishNothing drives both query handlers on pools where
// the command halves DO publish, against a recording publisher: zero events.
func TestQueryTools_PublishNothing(t *testing.T) {
	h := newHarness(t)
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: base}
	h.deps.SampleBacklog = usecases.NewSampleBacklog(h.pools, publisher, clock)
	h.deps.RebalanceDecision = usecases.NewRebalanceDecision(h.pools, publisher, clock)
	h.seedFlowFedPool(t, "pack-a", 5, 2) // over alarm: the commands would publish
	ctx := context.Background()

	telemetry, err := h.deps.peekBacklogTelemetry(ctx, backlogTelemetryInput{PathId: "pack-a"})
	if err != nil || !telemetry.OverAlarmThreshold || telemetry.BacklogDepth != 5 || telemetry.Mode != "FlowFed" {
		t.Fatalf("peekBacklogTelemetry = %+v, %v; want over-threshold FlowFed depth 5", telemetry, err)
	}
	rec, err := h.deps.peekRebalanceRecommendation(ctx, rebalanceInput{PathId: "pack-a"})
	if err != nil || rec.Action != "ThrottleUpstream" {
		t.Fatalf("peekRebalanceRecommendation = %+v, %v; want ThrottleUpstream", rec, err)
	}
	if n := len(publisher.Events()); n != 0 {
		t.Fatalf("query tools published %d events, want 0", n)
	}

	// Control: the command halves on the same pool still publish.
	if _, err := h.deps.getBacklogTelemetry(ctx, backlogTelemetryInput{PathId: "pack-a"}); err != nil {
		t.Fatalf("getBacklogTelemetry: %v", err)
	}
	if n := len(publisher.Events()); n != 1 {
		t.Fatalf("control: command published %d events, want 1", n)
	}
}

// TestQueryTools_RejectBadPathIds pins the shared argument validation and
// repository not-found path of both query handlers.
func TestQueryTools_RejectBadPathIds(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	for _, in := range []string{"", "no-such-path"} {
		if _, err := h.deps.peekBacklogTelemetry(ctx, backlogTelemetryInput{PathId: in}); err == nil {
			t.Errorf("peekBacklogTelemetry(%q): expected error", in)
		}
		if _, err := h.deps.peekRebalanceRecommendation(ctx, rebalanceInput{PathId: in}); err == nil {
			t.Errorf("peekRebalanceRecommendation(%q): expected error", in)
		}
	}
}

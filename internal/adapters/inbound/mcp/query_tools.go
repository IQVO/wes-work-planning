package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// Command-query separation on the MCP surface (ADR-0055).
//
// get_backlog_telemetry and get_rebalance_recommendation run COMMAND use
// cases that publish events (ADR-0037), so they are authority L3. A
// read-only agent — the warehouse-ops-agent LLM reasoner refuses L3 tools
// — needs the same answers without the side effect. The peek_* tools are
// that query half: the same read model, served by the side-effect-free
// PeekBacklogTelemetry / PeekRebalanceRecommendation use cases, which hold
// no publisher. "peek" (look without disturbing) keeps the get_* names
// stable for existing callers and makes the no-side-effect contract
// visible in the name an allow-list pins.
//
// The queries are derived from the command use cases already in Deps
// (SampleBacklog.Peek, RebalanceDecision.Peek: the same pool repository),
// so the composition roots need no new wiring.

// --- peek_backlog_telemetry (L1) ---------------------------------------------

func (d Deps) peekBacklogTelemetry(ctx context.Context, in backlogTelemetryInput) (backlogTelemetry, error) {
	pathId, err := parsePathId(in.PathId)
	if err != nil {
		return backlogTelemetry{}, err
	}
	snapshot, err := d.SampleBacklog.Peek().Execute(ctx, usecases.PeekBacklogTelemetryRequest{PathId: pathId})
	if err != nil {
		return backlogTelemetry{}, err
	}
	return toBacklogTelemetry(snapshot), nil
}

// --- peek_rebalance_recommendation (L2) --------------------------------------

func (d Deps) peekRebalanceRecommendation(ctx context.Context, in rebalanceInput) (rebalanceRecommendation, error) {
	pathId, err := parsePathId(in.PathId)
	if err != nil {
		return rebalanceRecommendation{}, err
	}
	rec, err := d.RebalanceDecision.Peek().Execute(ctx, usecases.PeekRebalanceRecommendationRequest{PathId: pathId})
	if err != nil {
		return rebalanceRecommendation{}, err
	}
	return toRebalanceRecommendation(rec), nil
}

// registerQueryTools adds the two query tools. Read-only, not destructive,
// idempotent (the same pool state gives the same answer and changes
// nothing). The telemetry read is L1; the rebalance answer is a computed
// proposal that raises no event, so it is L2 (ADR-0054 level definitions).
func (d Deps) registerQueryTools(server *mcp.Server) {
	notDestructive := false
	query := &mcp.ToolAnnotations{ReadOnlyHint: true, DestructiveHint: &notDestructive, IdempotentHint: true}

	addTool(server, &mcp.Tool{
		Name:        "peek_backlog_telemetry",
		Description: "Return the live backlog read model for a process path: pending backlog depth, released WIP, feed mode (ReleaseFed or FlowFed), and whether it is over its alarm threshold. Read-only: it publishes no event, even when the pool is over its alarm threshold. Same answer as get_backlog_telemetry, which publishes BacklogThresholdBreached; prefer this tool for monitoring and diagnosis.",
		Annotations: query,
		Meta:        authorityMeta(authorityL1),
	}, d.peekBacklogTelemetry)

	addTool(server, &mcp.Tool{
		Name:        "peek_rebalance_recommendation",
		Description: "Propose the Drum-Buffer-Rope flow-balancing action for a process path: NoActionNeeded, ThrottleUpstream (a flow-fed path over its alarm threshold), or ReassignLabor (a release-fed path saturated at its WIP limit with work still backlogged). A proposal only: it publishes no event. Same answer as get_rebalance_recommendation, which publishes PathThrottled or LaborReassignmentFlagged; prefer this tool to advise a human.",
		Annotations: query,
		Meta:        authorityMeta(authorityL2),
	}, d.peekRebalanceRecommendation)
}

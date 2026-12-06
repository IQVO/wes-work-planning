package usecases

import (
	"context"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// Command-query separation for the flow read models (ADR-0055).
//
// SampleBacklog and RebalanceDecision are COMMANDS: besides answering with a
// read model they publish BacklogThresholdBreached / PathThrottled /
// LaborReassignmentFlagged through the outbox (ADR-0037), which is why their
// MCP tools are authority L3 (ADR-0054). PeekBacklogTelemetry and
// PeekRebalanceRecommendation are the matching QUERIES: the same
// calculation over the same pool state, with no publisher, no clock and no
// unit of work — they cannot raise an event or persist anything. Both
// halves share backlogSnapshotOf and rebalanceActionOf, so the answers can
// never drift apart.

// backlogSnapshotOf projects a pool into the backlog read model (without
// the optional ADR-0018 capacity fields, which only the command computes).
func backlogSnapshotOf(pathId shared.PathId, pool *release.WorkPool) BacklogSnapshot {
	modeName := "ReleaseFed"
	if pool.Mode() == release.FlowFed {
		modeName = "FlowFed"
	}
	return BacklogSnapshot{
		PathId:             pathId,
		BacklogDepth:       pool.BacklogDepth(),
		WIP:                pool.WIP(),
		Mode:               modeName,
		OverAlarmThreshold: pool.IsOverAlarmThreshold(),
	}
}

// rebalanceActionOf is the Drum-Buffer-Rope rule: a flow-fed pool over its
// alarm threshold throttles upstream; a release-fed pool saturated at its
// WIP limit with work still backlogged flags labor reassignment.
func rebalanceActionOf(pool *release.WorkPool) RebalanceAction {
	if pool.Mode() == release.FlowFed && pool.IsOverAlarmThreshold() {
		return ThrottleUpstream
	}
	if pool.Mode() == release.ReleaseFed && pool.WIP() >= pool.WIPLimit() && pool.BacklogDepth() > 0 {
		return ReassignLabor
	}
	return NoActionNeeded
}

// rebalanceRecommendationOf builds the rebalance read model for a pool.
func rebalanceRecommendationOf(pathId shared.PathId, pool *release.WorkPool) RebalanceRecommendation {
	return RebalanceRecommendation{
		PathId:       pathId,
		Action:       rebalanceActionOf(pool),
		BacklogDepth: pool.BacklogDepth(),
		WIP:          pool.WIP(),
	}
}

// PeekBacklogTelemetry answers the backlog read model of SampleBacklog
// without publishing anything (ADR-0055).
type PeekBacklogTelemetry struct {
	pools ports.WorkPoolRepo
}

func NewPeekBacklogTelemetry(pools ports.WorkPoolRepo) *PeekBacklogTelemetry {
	return &PeekBacklogTelemetry{pools: pools}
}

type PeekBacklogTelemetryRequest struct {
	PathId shared.PathId
}

func (q *PeekBacklogTelemetry) Execute(ctx context.Context, req PeekBacklogTelemetryRequest) (BacklogSnapshot, error) {
	pool, err := q.pools.FindByPathId(ctx, req.PathId)
	if err != nil {
		return BacklogSnapshot{}, err
	}
	return backlogSnapshotOf(req.PathId, pool), nil
}

// PeekRebalanceRecommendation answers the recommendation of
// RebalanceDecision without publishing anything (ADR-0055): a computed
// proposal, authority L2.
type PeekRebalanceRecommendation struct {
	pools ports.WorkPoolRepo
}

func NewPeekRebalanceRecommendation(pools ports.WorkPoolRepo) *PeekRebalanceRecommendation {
	return &PeekRebalanceRecommendation{pools: pools}
}

type PeekRebalanceRecommendationRequest struct {
	PathId shared.PathId
}

func (q *PeekRebalanceRecommendation) Execute(ctx context.Context, req PeekRebalanceRecommendationRequest) (RebalanceRecommendation, error) {
	pool, err := q.pools.FindByPathId(ctx, req.PathId)
	if err != nil {
		return RebalanceRecommendation{}, err
	}
	return rebalanceRecommendationOf(req.PathId, pool), nil
}

// Peek returns the side-effect-free query over this command's pool
// repository, so an adapter already holding the command needs no extra
// composition-root wiring to offer the query.
func (uc *SampleBacklog) Peek() *PeekBacklogTelemetry { return NewPeekBacklogTelemetry(uc.pools) }

// Peek returns the side-effect-free query over this command's pool
// repository (see SampleBacklog.Peek).
func (uc *RebalanceDecision) Peek() *PeekRebalanceRecommendation {
	return NewPeekRebalanceRecommendation(uc.pools)
}

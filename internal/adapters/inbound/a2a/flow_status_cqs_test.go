package a2a

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/release"
	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// seedPool saves a pool in the given mode holding units entries, the first
// released of them admitted, so a test can put the pool where the
// flow-balancing COMMANDS would publish.
func (h *harness) seedPool(t *testing.T, path string, mode release.FeedMode, wipLimit, alarm, units, released int) {
	t.Helper()
	pathId, err := shared.NewPathId(path)
	if err != nil {
		t.Fatalf("pathId(%q): %v", path, err)
	}
	pool := release.NewWorkPool(pathId, mode, wipLimit, alarm)
	for i := 0; i < units; i++ {
		if err := pool.Enqueue("seed-"+path+"-"+string(rune('a'+i)), shared.NewCPT(base.Add(time.Duration(i)*time.Minute))); err != nil {
			t.Fatalf("seed enqueue: %v", err)
		}
	}
	for i := 0; i < released; i++ {
		if _, err := pool.ReleaseNext(); err != nil {
			t.Fatalf("seed release: %v", err)
		}
	}
	if err := h.pools.Save(context.Background(), pool); err != nil {
		t.Fatalf("seed save: %v", err)
	}
}

// TestFlowStatus_PublishesNothing proves flow_status is a pure read (CQS,
// ADR-0056). On a flow-fed pool over its alarm threshold, SampleBacklog would
// publish BacklogThresholdBreached and RebalanceDecision PathThrottled
// (ADR-0037); the skill answers the same telemetry and ThrottleUpstream
// recommendation and the recording publisher sees zero new events.
func TestFlowStatus_PublishesNothing(t *testing.T) {
	h := newHarness(t)
	h.seedPool(t, "pack-a", release.FlowFed, 0, 2, 5, 0)
	before := len(h.publisher.Events())

	env, _ := run(t, h, ec(skillPart(skillFlowStatus, "pack-a")))

	if env.Problem != nil {
		t.Fatalf("unexpected problem: %+v", env.Problem)
	}
	fs := env.Data.FlowStatus
	if fs == nil || !fs.Telemetry.OverAlarmThreshold || fs.Telemetry.BacklogDepth != 5 || fs.Telemetry.Mode != "FlowFed" {
		t.Fatalf("flowStatus = %+v, want over-alarm FlowFed depth 5", fs)
	}
	if fs.Recommendation.Action != "ThrottleUpstream" {
		t.Fatalf("recommendation = %q, want ThrottleUpstream", fs.Recommendation.Action)
	}
	if n := len(h.publisher.Events()) - before; n != 0 {
		t.Fatalf("flow_status published %d events, want 0", n)
	}
}

// TestFlowStatus_ReassignLaborPublishesNothing covers the other event-raising
// branch: a release-fed pool saturated at its WIP limit with work backlogged
// (RebalanceDecision would publish LaborReassignmentFlagged).
func TestFlowStatus_ReassignLaborPublishesNothing(t *testing.T) {
	h := newHarness(t)
	h.seedPool(t, "pick-b", release.ReleaseFed, 1, 10, 2, 1)
	before := len(h.publisher.Events())

	env, _ := run(t, h, ec(skillPart(skillFlowStatus, "pick-b")))

	if env.Problem != nil || env.Data.FlowStatus == nil {
		t.Fatalf("unexpected answer: %+v", env)
	}
	if got := env.Data.FlowStatus.Recommendation.Action; got != "ReassignLabor" {
		t.Fatalf("recommendation = %q, want ReassignLabor", got)
	}
	if n := len(h.publisher.Events()) - before; n != 0 {
		t.Fatalf("flow_status published %d events, want 0", n)
	}
}

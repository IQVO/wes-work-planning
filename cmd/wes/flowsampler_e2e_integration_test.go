//go:build integration

package main

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/claudioed/wes-work-planning/internal/adapters/kafka/cloudevents"
)

// ADR-0057 end to end: the REAL cmd/wes binary on real Postgres and Kafka
// raises LaborReassignmentFlagged on its own. Nothing calls the telemetry or
// rebalance endpoints; the owner-side sampler observes the saturated pool,
// the outbox relay publishes the event, and a sustained condition is
// published once, not once per tick.
func TestRunRaisesFlowAlarmsWithNoCaller(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer cancel()
	env := startE2EInfra(t, ctx)
	t.Setenv(flowSamplerIntervalEnv, "200ms")
	startE2EService(t, ctx, env)
	pool, err := pgxpool.New(ctx, env.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	// A release-fed pool at its WIP limit (1) with work still backlogged.
	if code, body, _ := e2eDo(t, ctx, http.MethodPut, env.url("/paths/pick-flow/pool"), "", `{"mode":"ReleaseFed","wipLimit":1}`); code != http.StatusOK {
		t.Fatalf("configure pool = %d %s", code, body)
	}
	for _, unit := range []string{"wu-flow-1", "wu-flow-2"} {
		body := `{"workUnitId":"` + unit + `","cpt":"2026-12-06T18:00:00Z","reference":"order-` + unit + `"}`
		if code, resp, _ := e2eDo(t, ctx, http.MethodPost, env.url("/paths/pick-flow/work-units"), "key-"+unit, body); code != http.StatusCreated {
			t.Fatalf("enqueue %s = %d %s", unit, code, resp)
		}
	}
	if code, resp, _ := e2eDo(t, ctx, http.MethodPost, env.url("/paths/pick-flow/work-releases"), "key-flow-release", ""); code != http.StatusOK {
		t.Fatalf("release = %d %s", code, resp)
	}

	events := e2eEventsOn(t, ctx, env.brokers, cloudevents.TopicWorkPlanningEvents, "LaborReassignmentFlagged|pick-flow")
	if ev := events["LaborReassignmentFlagged|pick-flow"]; ev.Type() != "com.warehouse.wes.work-planning.workpool.LaborReassignmentFlagged" || ev.Key != "pick-flow" {
		t.Fatalf("LaborReassignmentFlagged envelope = type %q key %q", ev.Type(), ev.Key)
	}

	// Ten more ticks of the same condition publish nothing more.
	time.Sleep(2 * time.Second)
	const q = `SELECT count(*) FROM outbox_events WHERE topic = $1 AND event_type LIKE '%LaborReassignmentFlagged'`
	if n := e2eCount(t, ctx, pool, q, cloudevents.TopicWorkPlanningEvents); n != 1 {
		t.Fatalf("LaborReassignmentFlagged outbox rows = %d, want 1 (edge-triggered)", n)
	}
	// Shutdown is left to startE2EService's cleanup: the sampler's own stop is
	// covered by TestServing_StartFlowSampler and the schedule package tests.
}

package http_test

import (
	"net/http"
	"strings"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/wes-work-planning/internal/adapters/inbound/http"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/events"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// ADR-0052 over HTTP: automationBindings on PUT /paths/{id}/pool, and the
// 409 automation-capacity-held problem on POST /paths/{id}/work-releases.

func automationRouter(t *testing.T, mode automation.Mode) (http.Handler, *memory.AutomationCapacityRepo) {
	t.Helper()
	h := newTestHandlers()
	pools := memory.NewWorkPoolRepo()
	workUnits := memory.NewWorkUnitRepo()
	capacity := memory.NewAutomationCapacityRepo()
	publisher := events.NewLogPublisher(nil)
	clock := memory.FixedClock{At: time.Date(2026, 8, 21, 8, 0, 0, 0, time.UTC)}
	h.EnqueueWorkUnit = usecases.NewEnqueueWorkUnit(workUnits, pools, publisher, clock)
	h.ConfigurePool = usecases.NewConfigurePool(pools)
	h.ReleaseNextWork = usecases.NewReleaseNextWork(pools, workUnits, publisher, clock)
	if mode != automation.ModeOff {
		h.ReleaseNextWork.WithAutomation(capacity, mode, automation.Config{}, nil)
	}
	return inboundhttp.NewRouter(h, "wes-work-planning", nil), capacity
}

func seedUnit(t *testing.T, router http.Handler) {
	t.Helper()
	rec := doJSON(t, router, http.MethodPost, "/paths/pick-a/work-units", map[string]any{
		"workUnitId": "wu-1", "cpt": "2026-08-21T12:00:00Z", "reference": "ord-1",
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("enqueue = %d %s", rec.Code, rec.Body.String())
	}
}

func TestPutPool_AutomationBindingsRoundTrip(t *testing.T) {
	router, _ := automationRouter(t, automation.ModeEnforce)
	body := map[string]any{"mode": "ReleaseFed", "wipLimit": 5, "automationBindings": []map[string]string{{"kind": "ASRS", "id": "A1"}}}
	rec := doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", body)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"automationBindings":[{"kind":"ASRS","id":"A1"}]`) {
		t.Fatalf("PUT = %d %s, want 200 echoing the bindings", rec.Code, rec.Body.String())
	}
	legacy := doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", map[string]any{"mode": "ReleaseFed", "wipLimit": 5})
	if !strings.Contains(legacy.Body.String(), "A1") {
		t.Fatalf("a PUT without automationBindings dropped them: %s", legacy.Body.String())
	}
	cleared := doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", map[string]any{"mode": "ReleaseFed", "wipLimit": 5, "automationBindings": []map[string]string{}})
	if strings.Contains(cleared.Body.String(), "automationBindings") {
		t.Fatalf("an empty list must clear and omit the member: %s", cleared.Body.String())
	}
}

func TestPutPool_InvalidAutomationBindingIs400(t *testing.T) {
	router, _ := automationRouter(t, automation.ModeOff)
	for _, b := range []map[string]string{{"kind": "CONVEYOR", "id": "C1"}, {"kind": "ASRS", "id": ""}} {
		rec := doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", map[string]any{"mode": "ReleaseFed", "wipLimit": 5, "automationBindings": []map[string]string{b}})
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "/invalid-automation-binding") {
			t.Fatalf("binding %v: %d %s, want 400 invalid-automation-binding", b, rec.Code, rec.Body.String())
		}
	}
}

func TestPostRelease_HeldPoolIs409WithItsOwnProblemType(t *testing.T) {
	router, capacity := automationRouter(t, automation.ModeEnforce)
	seedUnit(t, router)
	doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", map[string]any{"mode": "ReleaseFed", "wipLimit": 5, "automationBindings": []map[string]string{{"kind": "ASRS", "id": "A1"}}})
	_, _ = capacity.Upsert(t.Context(), automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusUnavailable, MeasuredAt: time.Now()}, "e", time.Now())

	rec := doJSON(t, router, http.MethodPost, "/paths/pick-a/work-releases", nil)
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "/automation-capacity-held") || !strings.Contains(rec.Body.String(), "ASRS/A1") {
		t.Fatalf("release = %d %s, want 409 automation-capacity-held naming ASRS/A1", rec.Code, rec.Body.String())
	}
}

func TestPostRelease_ModeOffIgnoresBindingsAndCapacity(t *testing.T) {
	router, capacity := automationRouter(t, automation.ModeOff)
	seedUnit(t, router)
	doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", map[string]any{"mode": "ReleaseFed", "wipLimit": 5, "automationBindings": []map[string]string{{"kind": "ASRS", "id": "A1"}}})
	_, _ = capacity.Upsert(t.Context(), automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: automation.StatusUnavailable, MeasuredAt: time.Now()}, "e", time.Now())

	if rec := doJSON(t, router, http.MethodPost, "/paths/pick-a/work-releases", nil); rec.Code != http.StatusOK {
		t.Fatalf("release with mode off = %d %s, want 200 as before this feature", rec.Code, rec.Body.String())
	}
}

// The schema types automationBindings as an array (not nullable): null and a
// non-array are refused, never read as "absent" (found by the Schemathesis
// contract run).
func TestPutPool_AutomationBindingsMustBeAnArray(t *testing.T) {
	router, _ := automationRouter(t, automation.ModeOff)
	for name, value := range map[string]any{"null": nil, "an object": map[string]string{"kind": "ASRS", "id": "A1"}, "a string": "ASRS/A1"} {
		rec := doJSON(t, router, http.MethodPut, "/paths/pick-a/pool", map[string]any{"mode": "ReleaseFed", "wipLimit": 5, "automationBindings": value})
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "/malformed-request-body") {
			t.Errorf("%s: %d %s, want 400 malformed-request-body", name, rec.Code, rec.Body.String())
		}
	}
}

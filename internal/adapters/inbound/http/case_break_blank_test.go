package http_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A blank case-break looseBin or pickTaskId is a 400 invalid-case-break that
// names the field (the schema cannot state "not blank after trim" portably;
// the operation documents the rule).
func postWorkUnitRaw(t *testing.T, raw string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/paths/pick-a/work-units", bytes.NewReader([]byte(raw)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "case-break-blank-1")
	rec := httptest.NewRecorder()
	newTestRouter().ServeHTTP(rec, req)
	return rec
}

func TestEnqueueWorkUnit_BlankCaseBreakTextIs400NamingTheField(t *testing.T) {
	for name, tc := range map[string]struct{ body, detail string }{
		"loose-bin-vt":      {`{"workUnitId":"wu-1","cpt":"2026-08-21T12:00:00Z","reference":"r-1","sku":"sku-1","caseBreak":{"lpn":"LPN-1","looseBin":"\u000b","pickTaskId":"task-1"},"extra":[1]}`, "loose_bin is required"},
		"pick-task-nel":     {`{"workUnitId":"wu-1","cpt":"2026-08-21T12:00:00Z","reference":"r-1","sku":"sku-1","caseBreak":{"lpn":"LPN-1","looseBin":"LOOSE-A1","pickTaskId":"\u0085"}}`, "pick_task_id is required"},
		"loose-bin-mixture": {`{"workUnitId":"wu-1","cpt":"2026-08-21T12:00:00Z","reference":"r-1","sku":"sku-1","caseBreak":{"lpn":"LPN-1","looseBin":" \t\u00a0\u3000","pickTaskId":"task-1"}}`, "loose_bin is required"},
	} {
		t.Run(name, func(t *testing.T) {
			rec := postWorkUnitRaw(t, tc.body)
			requireProblem(t, rec, http.StatusBadRequest, "invalid-case-break")
			if !strings.Contains(rec.Body.String(), tc.detail) {
				t.Fatalf("detail does not name the field (%q): %s", tc.detail, rec.Body.String())
			}
		})
	}
}

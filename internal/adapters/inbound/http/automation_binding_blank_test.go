package http_test

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// The service refuses a binding whose id is only white space with a 400
// invalid-automation-binding: never accepted, never a 5xx. The OpenAPI schema
// cannot say "not blank after trim" portably, so the contract test accepts
// exactly this problem type for PUT /paths/{pathId}/pool (schemathesis.toml,
// scripts/contract_allowance.py); these tests pin the behaviour it relies on.

func putPoolRaw(t *testing.T, raw []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/paths/pick-a/pool", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	newTestRouter().ServeHTTP(rec, req)
	return rec
}

func requireProblem(t *testing.T, rec *httptest.ResponseRecorder, status int, slug string) {
	t.Helper()
	if rec.Code != status || !strings.Contains(rec.Body.String(), "/"+slug+`"`) ||
		!strings.HasPrefix(rec.Header().Get("Content-Type"), "application/problem+json") {
		t.Fatalf("got %d %s %s, want %d problem+json %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String(), status, slug)
	}
}

// The body Schemathesis generated in the failing contract run, byte for byte
// (testdata/pool_automation_whitespace_id.json): its third binding has the id
// "\u000b" next to random unknown keys.
func TestPutPool_FailingContractRunBodyIsA400InvalidAutomationBinding(t *testing.T) {
	raw, err := os.ReadFile("testdata/pool_automation_whitespace_id.json")
	if err != nil {
		t.Fatal(err)
	}
	rec := putPoolRaw(t, raw)
	requireProblem(t, rec, http.StatusBadRequest, "invalid-automation-binding")
	if !strings.Contains(rec.Body.String(), "automation binding needs a subsystem id") {
		t.Fatalf("detail does not name the rule: %s", rec.Body.String())
	}
}

// Two more bodies of the generated shape: random unknown keys next to kind/id
// and another kind of white space.
func TestPutPool_OtherWhitespaceOnlyBindingBodiesAre400(t *testing.T) {
	for name, raw := range map[string]string{
		"nel-and-unknown-keys":  `{"mode":"FlowFed","wipLimit":7,"automationBindings":[{"kind":"ASRS","id":"\u0085","\u0007x":[1,{"a":null}],"":{}}]}`,
		"nbsp-ideographic-last": `{"mode":"ReleaseFed","wipLimit":1,"automationBindings":[{"kind":"STATION","id":"S1"},{"if":[],"kind":"AMR_FLEET","id":"\u00a0\u3000 "}]}`,
		"empty":                 `{"mode":"FlowFed","wipLimit":7,"automationBindings":[{"kind":"ASRS","id":""}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			requireProblem(t, putPoolRaw(t, []byte(raw)), http.StatusBadRequest, "invalid-automation-binding")
		})
	}
}

// One character that is not white space is enough, wherever it sits.
func TestPutPool_BindingIDsWithANonWhiteSpaceCharacterAre200(t *testing.T) {
	for name, raw := range map[string]string{
		"padded":       `{"mode":"FlowFed","wipLimit":7,"automationBindings":[{"kind":"ASRS","id":" ASRS1 ","extra":true}]}`,
		"bom":          `{"mode":"FlowFed","wipLimit":7,"automationBindings":[{"kind":"ASRS","id":"\ufeff"}]}`,
		"zero-width":   `{"mode":"FlowFed","wipLimit":7,"automationBindings":[{"kind":"STATION","id":"\u200b"}]}`,
		"control-1c":   `{"mode":"FlowFed","wipLimit":7,"automationBindings":[{"kind":"AMR_FLEET","id":"\u001c"}]}`,
		"empty-clears": `{"mode":"FlowFed","wipLimit":7,"automationBindings":[]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if rec := putPoolRaw(t, []byte(raw)); rec.Code != http.StatusOK {
				t.Fatalf("got %d %s, want 200", rec.Code, rec.Body.String())
			}
		})
	}
}

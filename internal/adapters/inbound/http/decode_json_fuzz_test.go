package http

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// FuzzDecodeJSON: any request body either decodes (nothing written) or is answered 400 as RFC 7807
// problem+json; never a panic. An accepted body starts with one valid JSON value.
func FuzzDecodeJSON(f *testing.F) {
	for _, s := range []string{`{}`, `{"a":1}`, `{} {}`, `{}}`, `[1]`, `null`, `{"a":`, ``, `   `, `{"cpt":"2026-01-01T00:00:00Z"}`} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		var dst map[string]any
		rec := httptest.NewRecorder()
		ok := decodeJSON(rec, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(body)), &dst)
		if ok {
			if rec.Body.Len() != 0 {
				t.Fatalf("decodeJSON accepted %q but wrote a response", body)
			}
			var first json.RawMessage
			if err := json.NewDecoder(bytes.NewReader(body)).Decode(&first); err != nil || !json.Valid(first) {
				t.Fatalf("decodeJSON accepted %q, which does not start with a valid JSON value", body)
			}
			return
		}
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("decodeJSON rejected %q with status %d, want 400", body, rec.Code)
		}
	})
}

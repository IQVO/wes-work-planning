package a2a

import (
	"encoding/json"
	"testing"

	a2alib "github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
)

// FuzzParseSkillRequestText: any text part either parses into a skill request with a non-empty
// skill name or is answered as a malformed-request problem; never a panic and never both.
func FuzzParseSkillRequestText(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"skill":"flow_status","arguments":{"pathId":"p"}}`, `{"skill":""}`, `[1]`, `null`, `{"skill":`, `{"skill":"x"}{"skill":"y"}`, `hello`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, text string) {
		ec := &a2asrv.ExecutorContext{Message: a2alib.NewMessage(a2alib.MessageRoleUser, a2alib.NewTextPart(text))}
		req, prob := parseSkillRequest(ec)
		if prob == nil && req.Skill == "" {
			t.Fatalf("parseSkillRequest(%q) accepted a request without a skill", text)
		}
		if prob == nil && !json.Valid([]byte(text)) {
			t.Fatalf("parseSkillRequest accepted a document that is not valid JSON: %q", text)
		}
		if prob != nil && prob.summary() == "" {
			t.Fatalf("parseSkillRequest(%q) answered a problem without a summary", text)
		}
	})
}

// FuzzParsePathId: the A2A path-id argument is accepted exactly when non-empty.
func FuzzParsePathId(f *testing.F) {
	for _, s := range []string{"", "pick-a", " ", "\x00"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		id, err := parsePathId(s)
		if (err == nil) != (s != "") {
			t.Fatalf("parsePathId(%q) error = %v", s, err)
		}
		if err == nil && id.String() != s {
			t.Fatalf("parsePathId(%q).String() = %q", s, id.String())
		}
	})
}

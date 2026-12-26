package http_test

import (
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

// The OpenAPI document cannot state "not blank after trimming" portably
// (ECMA-262, Python re and Go disagree on U+0085, U+FEFF, U+001C..U+001F) and
// a request pattern is an oasdiff ERR, so the domain rules stay authoritative
// and the document SAYS them: the exact rule in the description of the field,
// and the 400 with its problem type declared on the operations that raise it.

const mainSpecPath = "../../../../apis/openapi.yaml"

func loadMainSpec(t *testing.T) *openapi3.T {
	t.Helper()
	doc, err := openapi3.NewLoader().LoadFromFile(mainSpecPath)
	if err != nil {
		t.Fatalf("load %s: %v", mainSpecPath, err)
	}
	return doc
}

func flat(s string) string { return strings.Join(strings.Fields(s), " ") }

func requireMentions(t *testing.T, what, text string, wants ...string) {
	t.Helper()
	text = flat(text)
	for _, w := range wants {
		if !strings.Contains(text, w) {
			t.Errorf("%s does not say %q:\n%s", what, w, text)
		}
	}
}

func TestSpecDescribesTheNonBlankRule(t *testing.T) {
	doc := loadMainSpec(t)
	schemas := doc.Components.Schemas
	for _, f := range []struct {
		schema, field, slug string
	}{
		{"AutomationBinding", "id", "invalid-automation-binding"},
		{"CaseBreak", "looseBin", "invalid-case-break"},
		{"CaseBreak", "pickTaskId", "invalid-case-break"},
	} {
		prop := schemas[f.schema].Value.Properties[f.field].Value
		requireMentions(t, f.schema+"."+f.field, prop.Description,
			"at least one non-white-space character", "the service trims", "400 "+f.slug)
		if prop.Pattern != "" {
			t.Errorf("%s.%s carries a pattern: a request pattern is an oasdiff ERR (see the ADR amendment)", f.schema, f.field)
		}
	}
}

func TestSpecDeclaresTheRefusalsOfTheOperations(t *testing.T) {
	doc := loadMainSpec(t)
	byID := map[string]*openapi3.Operation{}
	for _, item := range doc.Paths.Map() {
		for _, op := range item.Operations() {
			byID[op.OperationID] = op
		}
	}
	want := map[string][]string{
		"configurePool":     {"invalid-automation-binding", "white-space-only `id`"},
		"enqueueWorkUnit":   {"invalid-case-break", "blank `looseBin` or `pickTaskId`", "idempotency-key-invalid"},
		"releaseNextWork":   {"idempotency-key-invalid"},
		"rebalanceDecision": {"idempotency-key-invalid"},
		"recordCompletion":  {"idempotency-key-invalid"},
	}
	for id, wants := range want {
		op := byID[id]
		if op == nil {
			t.Fatalf("operation %s is not in the spec", id)
		}
		resp := op.Responses.Value("400")
		if resp == nil || resp.Value == nil {
			t.Fatalf("%s declares no 400", id)
		}
		if _, ok := resp.Value.Content["application/problem+json"]; !ok {
			t.Errorf("%s: 400 is not application/problem+json", id)
		}
		requireMentions(t, id+" 400", *resp.Value.Description, wants...)
	}
}

func TestSpecDescribesTheIdempotencyKeyRule(t *testing.T) {
	doc := loadMainSpec(t)
	key := doc.Components.Parameters["IdempotencyKey"].Value
	requireMentions(t, "Idempotency-Key parameter", key.Description,
		"1 to 128 printable ASCII characters (0x21-0x7E, spaces allowed inside", "400 idempotency-key-invalid", "400 idempotency-key-required")
	if key.Schema.Value.Pattern != "" {
		t.Errorf("Idempotency-Key carries a pattern: a request-parameter pattern is an oasdiff ERR on four operations")
	}
}

package mcp

import "testing"

// FuzzParseBacklogURI: an accepted URI names exactly one non-empty path segment and rebuilds to
// the same URI, so what a client sends is exactly what was parsed; everything else is an error.
func FuzzParseBacklogURI(f *testing.F) {
	for _, s := range []string{"", "telemetry://pick-a/backlog", "telemetry:///backlog", "telemetry://a/b/backlog", "http://x/backlog", "telemetry://backlog", "telemetry:///backlog/backlog"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, uri string) {
		id, err := parseBacklogURI(uri)
		if err != nil {
			if id != "" {
				t.Fatalf("parseBacklogURI(%q) returned %q together with an error", uri, id)
			}
			return
		}
		if id == "" {
			t.Fatalf("parseBacklogURI(%q) returned an empty path id without error", uri)
		}
		if rebuilt := backlogURIPrefix + id + backlogURISuffix; rebuilt != uri {
			t.Fatalf("parseBacklogURI(%q) = %q, which rebuilds to %q", uri, id, rebuilt)
		}
	})
}

// FuzzParsePathId: a tool argument is accepted exactly when it is non-empty, and an accepted one
// round-trips through String.
func FuzzParsePathId(f *testing.F) {
	for _, s := range []string{"", "pick-zone-a", " ", "\x00", "界"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		id, err := parsePathId(s)
		if (err == nil) != (s != "") {
			t.Fatalf("parsePathId(%q) error = %v, want an error exactly for the empty string", s, err)
		}
		if err == nil && id.String() != s {
			t.Fatalf("parsePathId(%q).String() = %q", s, id.String())
		}
	})
}

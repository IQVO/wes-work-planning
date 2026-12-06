// Agentic Standard v2 (AS-1): every MCP tool declares exactly one authority
// level (ADR-0054). A tool that forgets, or that changes state (publishes an
// event included) while claiming a read level, fails the build.
package mcp_test

import (
	"fmt"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// authorityKey is the pinned tools/list _meta key (contracts G2).
const authorityKey = "com.warehouse/authority"

// authorityOf returns the level a tool declares and whether it is a valid
// level string (L1..L4). L4 is a valid LEVEL; authorityViolation forbids it
// for write tools in this context (no ADR grants it).
func authorityOf(tool *sdk.Tool) (string, bool) {
	level, ok := tool.Meta[authorityKey].(string)
	if !ok {
		return "", false
	}
	switch level {
	case "L1", "L2", "L3", "L4":
		return level, true
	}
	return level, false
}

// authorityViolation returns why tool breaks the authority rule, or "".
func authorityViolation(tool *sdk.Tool) string {
	level, ok := authorityOf(tool)
	if !ok {
		return fmt.Sprintf("must declare exactly one authority level L1..L4 in Meta[%q], got %v", authorityKey, tool.Meta[authorityKey])
	}
	readOnly := tool.Annotations != nil && tool.Annotations.ReadOnlyHint
	switch {
	case !readOnly && level != "L3":
		return fmt.Sprintf("has ReadOnlyHint=false so it must be L3 (L4 is forbidden here), got %s", level)
	case readOnly && level != "L1" && level != "L2":
		return fmt.Sprintf("is read-only so it must be L1 or L2, got %s", level)
	}
	return ""
}

// wantAuthority is the per-tool level table of ADR-0054 and ADR-0055. The
// two get_* telemetry tools publish events (ADR-0037), so they are L3; their
// peek_* query halves publish nothing: the telemetry read is L1 and the
// computed rebalance proposal is L2 (ADR-0055).
var wantAuthority = map[string]string{
	"get_backlog_telemetry":         "L3",
	"get_rebalance_recommendation":  "L3",
	"peek_backlog_telemetry":        "L1",
	"peek_rebalance_recommendation": "L2",
	"release_next_work":             "L3",
	"get_release_throughput_report": "L1",
}

// TestEveryAgentToolDeclaresAuthority (MCP half; the A2A half lives in the
// a2a package under the same name) lists EVERY tool this server can
// advertise — the conditional report tool included — over the real
// Streamable HTTP handler and asserts: exactly one valid level per tool;
// every tool whose ReadOnlyHint is false is L3; every read-only tool is L1
// or L2; and each tool has the level ADR-0054 assigns it.
func TestEveryAgentToolDeclaresAuthority(t *testing.T) {
	tools := evalSurfaceTools(t)
	if len(tools) == 0 {
		t.Fatal("no tools registered; the sensor is looking at nothing")
	}
	seen := map[string]bool{}
	for _, tool := range tools {
		if v := authorityViolation(tool); v != "" {
			t.Errorf("tool %q %s", tool.Name, v)
		}
		wantLevel, known := wantAuthority[tool.Name]
		if !known {
			t.Errorf("unexpected tool %q on the registry", tool.Name)
			continue
		}
		if level, _ := authorityOf(tool); level != wantLevel {
			t.Errorf("tool %q authority = %q, want %q", tool.Name, level, wantLevel)
		}
		seen[tool.Name] = true
	}
	for name := range wantAuthority {
		if !seen[name] {
			t.Errorf("tool %q missing from the registry", name)
		}
	}
}

// TestToolAuthoritySensorFailsOnBadTools proves the sensor can fail.
func TestToolAuthoritySensorFailsOnBadTools(t *testing.T) {
	cases := []struct {
		name     string
		readOnly bool
		meta     sdk.Meta
		bad      bool
	}{
		{"read L1", true, sdk.Meta{authorityKey: "L1"}, false},
		{"read L2", true, sdk.Meta{authorityKey: "L2"}, false},
		{"write L3", false, sdk.Meta{authorityKey: "L3"}, false},
		{"missing", true, nil, true},
		{"not a string", true, sdk.Meta{authorityKey: 1}, true},
		{"unknown level", true, sdk.Meta{authorityKey: "L5"}, true},
		{"write L4", false, sdk.Meta{authorityKey: "L4"}, true},
		{"write L1", false, sdk.Meta{authorityKey: "L1"}, true},
		{"read L3", true, sdk.Meta{authorityKey: "L3"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tool := &sdk.Tool{Name: "probe", Meta: tc.meta, Annotations: &sdk.ToolAnnotations{ReadOnlyHint: tc.readOnly}}
			if got := authorityViolation(tool) != ""; got != tc.bad {
				t.Fatalf("violation=%v, want %v", got, tc.bad)
			}
		})
	}
}

package mcp

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Agentic Standard v2 (AS-1): every tool this server registers declares
// exactly one authority level in its Meta under authorityMetaKey (ADR-0054).
// The levels are the strings L1..L4 (contracts G1): L1 reads facts, L2 is a
// pure recommendation that raises no event, L3 changes state, L4 is an
// autonomous write with no human gate. The rebalance recommendation tool
// get_rebalance_recommendation PUBLISHES PathThrottled/LaborReassignmentFlagged
// (ADR-0037), so it is L3; its side-effect-free query half
// peek_rebalance_recommendation is a pure proposal, so it is L2 (ADR-0055).
// NO ADR grants L4, so only the three levels in use are declared as
// constants — the repo's unused checker fails on dead ones.
const (
	// authorityMetaKey is the tools/list _meta key carrying a tool's level.
	authorityMetaKey = "com.warehouse/authority"
	// authorityL1 reads facts and changes nothing.
	authorityL1 = "L1"
	// authorityL2 is a computed recommendation that raises no event and
	// changes nothing; a human (or an L3 caller) decides whether to act.
	authorityL2 = "L2"
	// authorityL3 changes state (a published event included); the caller is
	// accountable.
	authorityL3 = "L3"
)

// authorityMeta is the Meta a tool registers to declare its authority level.
// The level is a declaration for callers and reviewers, not access control:
// the surface stays unauthenticated like REST (ADR-0016).
func authorityMeta(level string) mcp.Meta { return mcp.Meta{authorityMetaKey: level} }

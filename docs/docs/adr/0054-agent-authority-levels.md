---
id: 0054-agent-authority-levels
slug: /adr/0054-agent-authority-levels
title: "0054. Agent authority levels on every MCP tool and A2A skill (AS-1)"
sidebar_label: "54. Agent authority levels (AS-1)"
sidebar_position: 54
description: "ADR 0054: every MCP tool declares an authority level in its _meta (com.warehouse/authority) and every A2A skill carries an authority:L<n> tag. All three always-on tools and both skills are L3 (they publish events or release work); the conditional report tool is L1. Runtime sensors fail the build on a missing or inconsistent level."
---

# 0054. Agent authority levels on every MCP tool and A2A skill (AS-1)

Date: 2026-12-06

## Status

Accepted. Applies Agentic Standard v2 rule AS-1 (warehouse-docs
`docs/architecture/agentic-standard.md`) to this context. Builds on
[ADR-0008](./0008-mcp-inbound-adapter.md),
[ADR-0037](./0037-mcp-annotations-for-event-raising-tools.md) and
[ADR-0046](./0046-a2a-inbound-adapter.md); changes no annotation and no
behaviour.

## Context

The fleet capability graph (warehouse-docs
`docs/architecture/agent-capability-graph.json`) lists every agent-facing
route with the authority level it declares. This context declared none, so
its three MCP tools and two A2A skills showed as `unclassified`, and agents
that gate on the level (the warehouse-ops-agent reasoner allow-list) had to
carry them on an exception list.

AS-1 has four levels:

| Level | Meaning |
|---|---|
| L1 | read: changes nothing |
| L2 | read-only recommendation or proposal: `readOnlyHint: true`, raises no event |
| L3 | write: changes state; the caller is accountable |
| L4 | autonomous write with no human gate; needs its own ADR |

The fleet catalogue gate refuses an L1/L2 tool whose annotations say
`readOnlyHint: false`.

`get_backlog_telemetry` and `get_rebalance_recommendation` look like reads,
and the rebalance tool returns a recommendation, which would normally be L2.
But ADR-0037 established that the use cases behind them publish domain events
(`BacklogThresholdBreached`; `PathThrottled` / `LaborReassignmentFlagged`)
through the outbox, and an event that other contexts act on cannot be
recalled. That is why they are annotated `readOnlyHint: false`,
`destructiveHint: true`. The A2A `flow_status` skill runs the same two use
cases.

## Decision

We will declare one level per tool and skill, from what its handler does:

| Surface | Name | Level | Why |
|---|---|---|---|
| MCP tool | `get_backlog_telemetry` | **L3** | `SampleBacklog` publishes `BacklogThresholdBreached` when the pool is over its alarm threshold (ADR-0037). Not L1: a call can change state downstream. |
| MCP tool | `get_rebalance_recommendation` | **L3** | Returns a recommendation, but `RebalanceDecision` publishes `PathThrottled` / `LaborReassignmentFlagged` on every `ThrottleUpstream` / `ReassignLabor` answer (ADR-0037). L2 requires "raises no event", so it cannot be L2. |
| MCP tool | `release_next_work` | **L3** | Releases a work unit and publishes `WorkReleased`. |
| MCP tool | `get_release_throughput_report` (registered only with `REPORTS_BASE_URL`) | L1 | Reads the wes-reports REST service; `readOnlyHint: true`. |
| A2A skill | `flow_status` | **L3** | Runs `SampleBacklog` and `RebalanceDecision`, so it publishes the same events as the two telemetry tools. Its card tag changes from `read` to `write` so the tag agrees with the level. |
| A2A skill | `release_next_work` | **L3** | Same use case as the MCP tool. |

1. MCP: every `mcp.Tool` carries `Meta: authorityMeta(<level>)`, which sets
   `_meta["com.warehouse/authority"]` (`internal/adapters/inbound/mcp/authority.go`).
   The conditional report tool is tagged as well.
2. A2A: every skill on the Agent Card carries exactly one `authority:L<n>`
   tag.
3. `testdata/tool_registry.golden` gains a 4th column, `authority` (TSV:
   name, readOnly, destructive, authority).
4. Sensors: `TestEveryAgentToolDeclaresAuthority` in both adapters. The MCP
   half lists every tool the server can advertise (report tool included)
   over the real Streamable HTTP handler and asserts exactly one valid level,
   `readOnlyHint: false` means L3, read-only means L1 or L2, and the level in
   the table above. The A2A half does the same for card skills (`write` tag
   means L3). Both have self-tests proving the sensor can fail.
5. No annotation changes. The telemetry tools keep `readOnlyHint: false`;
   setting it to `true` would contradict ADR-0037.

The level declares intent for callers and reviewers. It is not access
control: the surfaces stay unauthenticated (ADR-0016). No tool or skill gains
L4.

## Consequences

- **Easier:** the capability graph classifies all five routes, and an agent
  can decide whether to call a tool from the level alone.
- **Harder:** an agent that only calls L1/L2 tools on its own cannot call
  the two telemetry tools or `flow_status` without a human gate or an
  explicit exception. That is the honest result of ADR-0037, not something
  this record adds. A truly side-effect-free telemetry read (an L1 tool, or
  an L2 recommendation) needs a use case that does not publish. That would
  be a new tool, and it is out of scope here.
- **Tag change:** `flow_status` no longer carries the `read` tag. The skill
  and its answer are unchanged; a caller that filters skills on the `read`
  tag will now see `write`, which matches what ADR-0037 already said about
  the same use cases.
- **Adding a tool or skill** means choosing its level in the same change:
  the sensors fail on a missing or inconsistent level, and the golden fails
  on an unreviewed one.

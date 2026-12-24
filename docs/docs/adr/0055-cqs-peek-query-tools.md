---
id: 0055-cqs-peek-query-tools
slug: /adr/0055-cqs-peek-query-tools
title: "0055. Side-effect-free peek query tools for backlog telemetry and rebalance (CQS)"
sidebar_label: "55. CQS peek query tools"
sidebar_position: 55
description: "ADR 0055: command-query separation for the two event-raising MCP read tools. New side-effect-free use cases PeekBacklogTelemetry / PeekRebalanceRecommendation and MCP tools peek_backlog_telemetry (L1) and peek_rebalance_recommendation (L2), readOnlyHint true, raising no event; the get_* L3 tools stay unchanged. Read-only agents such as the warehouse-ops-agent reasoner use the peek_* tools."
---

# 0055. Side-effect-free peek query tools for backlog telemetry and rebalance (CQS)

Date: 2026-12-06

## Status

Accepted. Builds on [ADR-0037](./0037-mcp-annotations-for-event-raising-tools.md)
and [ADR-0054](./0054-agent-authority-levels.md); changes neither of their
tools.

## Context

`get_backlog_telemetry` and `get_rebalance_recommendation` answer with a read
model, but their use cases (`SampleBacklog`, `RebalanceDecision`) publish
`BacklogThresholdBreached`, `PathThrottled` and `LaborReassignmentFlagged`
through the outbox (ADR-0037). ADR-0054 therefore classified both tools as
**L3**.

The warehouse-ops-agent LLM reasoner is read-only: it refuses L3 tools at boot.
Its allow-list still names both tools, under a "pending unclassified"
exception. As a result, an LLM diagnosis loop can publish domain events that
other contexts act on, and once the agent's pinned capability graph is
refreshed the reasoner will refuse to boot.

The read and the publish are separable. The answer depends only on pool
state. The event is a side effect added on top. Callers that want to *look*
should not have to *signal*.

## Decision

We will split each of the two operations into a command and a query
(command-query separation).

1. **Query use cases.** `usecases.PeekBacklogTelemetry` and
   `usecases.PeekRebalanceRecommendation` take only a `ports.WorkPoolRepo`.
   They have no publisher, no clock and no unit of work, so they cannot
   publish or persist anything. They return the same `BacklogSnapshot` and
   `RebalanceRecommendation` as the commands.
2. **One shared calculation.** The commands and the queries call the same pure
   helpers (`backlogSnapshotOf`, `rebalanceActionOf`,
   `rebalanceRecommendationOf`), so the two answers cannot drift apart. The
   commands keep their behaviour and their events.
3. **New MCP tools.** The old tools stay unchanged:

   | Tool | Authority | Annotations | Use case |
   |---|---|---|---|
   | `peek_backlog_telemetry` | **L1** | `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true` | `PeekBacklogTelemetry` |
   | `peek_rebalance_recommendation` | **L2** (a computed proposal that raises no event) | `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true` | `PeekRebalanceRecommendation` |

   Each description says the tool publishes no event and names the `get_*`
   tool that does.
4. **Naming.** We use the `peek_` prefix (look without disturbing) and
   reject two alternatives:
   - Renaming the `get_*` tools would break current callers and the fleet
     snapshot.
   - A `query_` or second `get_` variant would hide the difference in the
     name that an allow-list pins.

   The names match the charter's `^[a-z]+(_[a-z]+)+$` pattern and are unique
   in the fleet snapshot.
5. **Wiring.** `SampleBacklog.Peek()` and `RebalanceDecision.Peek()` return
   the query over the same pool repository. The MCP adapter derives the
   queries from the commands it already holds, so `cmd/mcp` needs no new
   wiring.
6. **Guidance.** The `balance_flow` prompt and the server instructions now
   point read-only work at the `peek_*` tools. Use the `get_*` tools only when
   the caller is accountable for raising the signal.

**The warehouse-ops-agent reasoner should use `peek_backlog_telemetry` and
`peek_rebalance_recommendation`.** Replace the two `get_*` entries on its
allow-list with them, refresh its pinned capability graph, and drop the
"pending unclassified" exceptions for this context.

## Tool budget

The default surface grows from 3 to 5 tools, or 6 with the conditional report
tool. The charter budget pinned by `TestGovernance_ToolCountWithinBudget` is
8, so no limit changes.

## Consequences

- A read-only agent can diagnose flow without triggering
  `BacklogThresholdBreached` / `PathThrottled` / `LaborReassignmentFlagged`.
  Those events now come only from callers that choose to raise them.
- Tests:
  - `peek_flow_test.go` proves that each query records zero events on a pool
    where the command publishes, and that query and command return the same
    answer.
  - `query_tools_test.go` and the godog eval scenarios check the same over
    the MCP handler and the real Streamable HTTP transport.
  - `TestEveryAgentToolDeclaresAuthority` pins L1 and L2.
  - `tool_registry.golden` and `fleet_tool_snapshot.golden` list both tools.
- The fleet snapshot is "kept identical in all eight repos". The other
  repos' copies need the two new `wes-work-planning` lines the next time
  they are touched. Their tests check only uniqueness and their own tools,
  so nothing breaks in the meantime.
- The A2A `flow_status` skill and the `telemetry://{pathId}/backlog`
  resource still run the commands. Splitting them is out of scope here.

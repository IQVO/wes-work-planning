---
id: 0056-a2a-flow-status-and-backlog-resource-are-queries
slug: /adr/0056-a2a-flow-status-and-backlog-resource-are-queries
title: "0056. The A2A flow_status skill and the telemetry backlog resource run the peek queries (CQS)"
sidebar_label: "56. flow_status and backlog resource are queries"
sidebar_position: 56
description: "ADR 0056: completes the CQS split of ADR-0055 on the two read surfaces it left on the commands. The A2A flow_status skill runs PeekBacklogTelemetry + PeekRebalanceRecommendation, publishes nothing and is re-tagged read / authority:L2; the MCP resource telemetry://{pathId}/backlog runs PeekBacklogTelemetry and publishes nothing."
---

# 0056. The A2A flow_status skill and the telemetry backlog resource run the peek queries (CQS)

Date: 2026-12-06

## Status

Accepted. Completes [ADR-0055](./0055-cqs-peek-query-tools.md). Changes the
`flow_status` row of [ADR-0054](./0054-agent-authority-levels.md) (L3 →
L2) and the `flow_status` side-effect note of
[ADR-0046](./0046-a2a-inbound-adapter.md). Supersedes the "the resource is
NOT an alternative" note of
[ADR-0037](./0037-mcp-annotations-for-event-raising-tools.md).

## Context

ADR-0055 added side-effect-free queries (`PeekBacklogTelemetry`,
`PeekRebalanceRecommendation`) next to the commands `SampleBacklog` and
`RebalanceDecision`, and exposed them as the MCP tools `peek_*`. It left two
read surfaces on the commands:

- the A2A skill `flow_status`, which therefore publishes
  `BacklogThresholdBreached` / `PathThrottled` / `LaborReassignmentFlagged`
  and which ADR-0054 had to tag `write` / `authority:L3` for that reason
  alone;
- the MCP resource `telemetry://{pathId}/backlog`, a resource read that
  publishes `BacklogThresholdBreached` on an over-threshold pool.

A read must not publish domain events (command-query separation). Neither
surface is the place where a caller decides to raise a flow-balancing
signal: the `get_*` MCP tools and the REST routes stay for that.

## Decision

1. **`flow_status` runs the queries.** `a2a.Deps` holds
   `PeekBacklogTelemetry` and `PeekRebalanceRecommendation` instead of the
   two commands, so the skill cannot publish by construction (no publisher
   and no unit of work reach it). `cmd/a2a` wires the queries over the same
   pool repository. The answer (`flowStatus`: telemetry + recommendation) is
   unchanged — the queries share the commands' pure helpers (ADR-0055).
2. **`flow_status` is L2, tagged `read`.** It answers telemetry plus a
   computed proposal and raises no event: L2 per the ADR-0054 definitions.
   Card tags become `wes, flow-balancing, telemetry, read, authority:L2`; the
   skill description says it publishes no event. `release_next_work` stays
   `write` / L3. `TestEveryAgentToolDeclaresAuthority` pins L2.
3. **The backlog resource runs `PeekBacklogTelemetry`** (derived through
   `SampleBacklog.Peek()`, like the `peek_*` tools, so `cmd/mcp` needs no new
   wiring). Its JSON body is unchanged and is now the same as
   `peek_backlog_telemetry`. The resource description says it publishes no
   event.
4. **Proof.** Recording-publisher tests show zero events on pools where the
   commands DO publish: `flow_status` on a flow-fed over-threshold pool
   (ThrottleUpstream) and on a release-fed pool at its WIP limit with
   backlog (ReassignLabor) — `flow_status_cqs_test.go`; the resource on a
   flow-fed over-threshold pool, read through a real MCP client session —
   `resources_test.go`.

## Consequences

- No read surface of this context publishes any more: events come only from
  `get_backlog_telemetry`, `get_rebalance_recommendation`, the REST routes
  and the commands (`release_next_work`, enqueue, completion, consumers).
- A delegating agent can call `flow_status` without a human gate; a caller
  that filtered skills on the `read` tag sees `flow_status` again.
- A caller that relied on `flow_status` or the resource to raise
  `BacklogThresholdBreached` / `PathThrottled` / `LaborReassignmentFlagged`
  no longer does. None is known in the fleet (no context consumes these
  events; a human acts on them). Such a caller must use the `get_*` MCP
  tools or the REST routes.
- The fleet capability graph / agent catalogue that pins this card must be
  regenerated (`flow_status` L3 → L2). The released asset bundle under
  `system/<version>/` is a frozen snapshot and changes only with the next
  release.

---
id: tools
title: MCP tools, resources and prompts
sidebar_label: MCP tools
description: Every tool, resource template and prompt the cmd/mcp server exposes, with authority levels, input fields, read-only/destructive annotations and output shapes, captured from a live tools/list.
---

# MCP tools, resources and prompts

`cmd/mcp` is a separate binary serving the Model Context Protocol over
**Streamable HTTP** only (`github.com/modelcontextprotocol/go-sdk` v1.8.0),
as an inbound adapter over the same use cases as the REST API
([ADR-0008](../adr/0008-mcp-inbound-adapter.md)). It listens on `MCP_ADDR`
(default `:8090`) and mounts the MCP endpoint at **both `/` and `/mcp`**;
`GET /healthz` answers `{"status":"ok"}` for the probes. The surface is
**unauthenticated** ([ADR-0016](../adr/0016-remove-rest-mcp-static-bearer-auth.md));
keep it in-cluster. Server name `wes-work-planning-mcp`, version `1.0.0`.

The tool list below was captured from a live `tools/list` against a local
build (`MCP_ADDR=127.0.0.1:18190`, `REPORTS_BASE_URL` set); the registry is
also pinned by `internal/adapters/inbound/mcp/testdata/tool_registry.golden`.

## Tools

| Tool | Authority | Annotations | Input (required unless marked optional) | Output | Use case |
|---|---|---|---|---|---|
| `get_backlog_telemetry` | L3 | `readOnlyHint: false`, **`destructiveHint: true`**, `idempotentHint: false` (publishes `BacklogThresholdBreached`, [ADR-0037](../adr/0037-mcp-annotations-for-event-raising-tools.md)) | `pathId` (string, non-empty) | `{pathId, backlogDepth, wip, mode, overAlarmThreshold}` | `SampleBacklog` |
| `get_rebalance_recommendation` | L3 | `readOnlyHint: false`, **`destructiveHint: true`**, `idempotentHint: false` (publishes `PathThrottled` / `LaborReassignmentFlagged`, ADR-0037) | `pathId` | `{pathId, action, backlogDepth, wip}`; `action` is `NoActionNeeded`, `ThrottleUpstream` or `ReassignLabor` | `RebalanceDecision` |
| `peek_backlog_telemetry` | L1 | `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true` (publishes nothing, [ADR-0055](../adr/0055-cqs-peek-query-tools.md)) | `pathId` | same as `get_backlog_telemetry` | `PeekBacklogTelemetry` |
| `peek_rebalance_recommendation` | L2 | `readOnlyHint: true`, `destructiveHint: false`, `idempotentHint: true` (a proposal; publishes nothing, ADR-0055) | `pathId` | same as `get_rebalance_recommendation` | `PeekRebalanceRecommendation` |
| `release_next_work` | L3 | `readOnlyHint: false`, **`destructiveHint: true`**, `idempotentHint: false` | `pathId` | `{workUnitId, cpt, ref}` of the released unit | `ReleaseNextWork` |
| `get_release_throughput_report` | L1 | `readOnlyHint: true`, `idempotentHint: false` | `from`, `to` (RFC3339, `[from, to)`); optional `pathId`, `granularity` | `{rows: [{pathId, hourBucket, workReleased, workUnitCompleted, backlogThresholdBreached, pathThrottled, rateDeviationDetected}]}` (`rateDeviationDetected` is reserved, always 0) | calls `GET /reports/throughput` on `cmd/wes-reports` ([`apis/openapi-reports.yaml`](https://github.com/IQVO/wes-work-planning/blob/develop/apis/openapi-reports.yaml)) |

Behaviour worth knowing:

- **Authority levels** ([ADR-0054](../adr/0054-agent-authority-levels.md),
  Agentic Standard AS-1): every tool declares its level in
  `_meta["com.warehouse/authority"]`. Three always-on tools are **L3**:
  `release_next_work` releases work, and the two `get_*` telemetry tools
  publish events (ADR-0037), so they are neither L1 reads nor L2
  recommendations. Their side-effect-free query halves are
  `peek_backlog_telemetry` (**L1**) and `peek_rebalance_recommendation`
  (**L2**, a computed proposal). The report tool is L1.
  `TestEveryAgentToolDeclaresAuthority` fails on a
  missing level or one that disagrees with `readOnlyHint`, and the golden
  registry pins the level as its 4th column.
- **Look with `peek_*`, signal with `get_*`**
  ([ADR-0055](../adr/0055-cqs-peek-query-tools.md), command-query
  separation): the `peek_*` tools return the same answer as their `get_*`
  twins, computed by the same pure helpers, but their use cases hold no
  publisher, so they never publish `BacklogThresholdBreached`,
  `PathThrottled` or `LaborReassignmentFlagged`. Read-only agents (the
  warehouse-ops-agent reasoner, which refuses L3 tools) use the `peek_*`
  tools; call a `get_*` tool only when you are accountable for raising
  the event. The `balance_flow` prompt follows this rule.
- **Registered conditionally**: `get_release_throughput_report` exists only
  when `REPORTS_BASE_URL` is set; it never opens the analytical database
  ([ADR-0011](../adr/0011-analytical-data-product.md)). Its HTTP client has a
  10 s timeout; a non-2xx from the reports service becomes a tool error.
- **Only `from` and `to` are required by the report tool's schema**
  (gap fix D16): `pathId` and `granularity` carry `omitempty`, so a call
  without them validates and means "all paths, hourly".
  `TestReportTool_OnlyTheWindowIsRequired` pins the schema, and the
  architecture fitness test `TestMCPOptionalToolInputsCarryOmitempty` fails
  on any tool input described as optional whose `json` tag lacks
  `omitempty`. `from` and `to` must be non-empty.
- **The two telemetry tools publish events, so they are not read-only**
  ([ADR-0037](../adr/0037-mcp-annotations-for-event-raising-tools.md)):
  `get_backlog_telemetry` runs `SampleBacklog`,
  which publishes `BacklogThresholdBreached` when the pool is over its alarm
  threshold — the same as `GET /paths/{pathId}/telemetry`.
  `get_rebalance_recommendation` publishes `PathThrottled` /
  `LaborReassignmentFlagged` on a `ThrottleUpstream` / `ReassignLabor`
  answer. Both are annotated `readOnlyHint: false`, `destructiveHint: true`
  (governance charter §4.2: a non-read-only tool is destructive) and
  `idempotentHint: false`, and their descriptions name the event, so a host
  that asks for confirmation before a non-read-only call asks here too.
- **`release_next_work`** applies the release policy: earliest CPT first,
  rejected when the path has no pool, the pool is empty or a `ReleaseFed`
  pool is at its WIP limit. The domain error text is returned as the tool
  error (`not found`, `no pending work in this pool`,
  `release-fed pool WIP limit reached`). `WorkReleased` goes through
  the same publisher contract as REST (outbox rows in Postgres,
  drained to Kafka by the `cmd/wes` relay), and the
  `wes.work_units.released` counter is incremented.
- An empty `pathId` is rejected before any use case runs:
  `invalid pathId "": must be a non-empty process path id`.
- Every call runs inside an OTel span `mcp.tool <name>` with attribute
  `mcp.tool.name`.

## Resource template

| URI template | MIME type | Content |
|---|---|---|
| `telemetry://{pathId}/backlog` | `application/json` | the same JSON as `peek_backlog_telemetry` for that path |

The resource runs the side-effect-free `PeekBacklogTelemetry` query: reading
it publishes no event, even when the pool is over its alarm threshold
([ADR-0056](../adr/0056-a2a-flow-status-and-backlog-resource-are-queries.md)).
`TestBacklogResource_PublishesNothing` proves it with a recording publisher.
A URI that does not match `telemetry://<one segment>/backlog` is rejected.

## Prompt

| Prompt | Purpose |
|---|---|
| `balance_flow` | standard operating procedure: read telemetry and the rebalance proposal with the side-effect-free `peek_*` tools, release only on a healthy or under-fed path, and escalate when a path stays over threshold or keeps hitting the WIP limit |

## Trying it

The server is plain JSON-RPC over HTTP: `initialize`, then reuse the
returned `Mcp-Session-Id` header.

```sh
# needs the same Postgres (already migrated by cmd/wes) and Kafka as cmd/wes
DATABASE_URL="postgres://wes:***@localhost:5432/wes?sslmode=disable" \
KAFKA_BROKERS=localhost:9092 go run ./cmd/mcp     # :8090

curl -si localhost:8090/mcp \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"curl","version":"0"}}}'
# -> 200, header Mcp-Session-Id: <id>, an SSE "data:" line with the result

curl -s localhost:8090/mcp -H 'Mcp-Session-Id: <id>' \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","method":"notifications/initialized"}'   # 202

curl -s localhost:8090/mcp -H 'Mcp-Session-Id: <id>' \
  -H 'Content-Type: application/json' -H 'Accept: application/json, text/event-stream' \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'
```

`cmd/mcp` has no stores of its own: `DATABASE_URL` and `KAFKA_BROKERS` are
mandatory (boot errors that name the variable, [ADR-0044](../adr/0044-postgres-and-kafka-are-the-only-runtime.md)), and it reads and writes
the same Postgres as `cmd/wes`. `get_backlog_telemetry` answers `not found`
until the path has a pool in that database.

## Deployment notes

- Chart: `mcp.enabled=true` deploys `<release>-mcp` (Service port 8090,
  probes on `/healthz`). `mcp.eventPublisher` (empty = inherit
  `config.eventPublisher`) and `mcp.reportsBaseUrl` (empty = this release's
  reports Service when `analytics.enabled`) feed the container.
- **One replica only**: Streamable HTTP sessions live in the process's
  memory, so the chart deliberately has no HPA for MCP
  ([ADR-0025](../adr/0025-horizontal-autoscaling-and-pgxpool-tuning.md)).
- Configuration: [MCP variables](../operations/configuration.md#cmdmcp--mcp-server-streamable-http).
- Governance rules every fleet MCP server follows:
  [MCP governance charter](./governance-charter.md).

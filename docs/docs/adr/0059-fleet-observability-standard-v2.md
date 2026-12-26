---
id: 0059-fleet-observability-standard-v2
title: "ADR-0059: Fleet observability standard v2"
---

# ADR-0059: Fleet observability standard v2

## Status

Accepted

## Context

The five binaries already exported traces, metrics and trace-correlated logs,
but with gaps: `/readyz` produced spans and request logs, MCP and A2A had their
own HTTP chain without a request log, the OLTP pool had no statistics, the
outbox relay and dead-letter writes had no producer span, the catalogue
consumer had no consumer span, and decode errors quoted the whole event
payload into logs, span status and `x-dlq-error`.

## Decision

Every binary follows the fleet standard:

- One HTTP chain, `internal/adapters/httpobs.UseObservability` (request id,
  span, RED metrics, request log, recovery); `/healthz` and `/readyz` are
  excluded. It lives outside `adapters/inbound/http`, which `cmd/a2a` must not
  import.
- `otelhttp` on the reports client; `otelpgx` tracer and pool statistics on
  every pgxpool.
- A producer span per relayed and per dead-lettered message, replacing the
  stored `traceparent`; a consumer span on every consumer (the catalogue
  consumer skips its boot replay unless a message fails).
- One span per MCP tool call, including calls the SDK refuses, and per A2A
  skill; names are bounded and statuses carry no client text.
- Decode errors name the fault and field only
  (`cloudevents.DataAs`, `cloudevents.Decode`); a Postgres error is logged as
  its SQLSTATE by the consumers and the A2A agent. The full Postgres cause
  stays in `x-dlq-error`.
- A fitness test fails on an unwrapped JSON log handler or an untraced pool.

## Consequences

- `x-dlq-error` for a payload that does not decode no longer carries the SDK's
  text; the dead-lettered body is still byte-identical.
- Domain validation errors still name the offending identifier or enum value.
- The `planning-mfe` frontend is static nginx and has no browser telemetry.

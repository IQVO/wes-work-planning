---
id: 0057-owner-side-flow-sampler
slug: /adr/0057-owner-side-flow-sampler
title: "0057. wes-work-planning raises its flow alarms itself (owner-side sampler, edge-triggered)"
sidebar_label: "57. Owner-side flow sampler"
sidebar_position: 57
description: "ADR 0057: cmd/wes samples every pooled path of an active family on a schedule (FLOW_SAMPLER_INTERVAL, default 30s) and raises BacklogThresholdBreached, PathThrottled and LaborReassignmentFlagged itself, with no external caller. Edge-triggered through per-path latches (flow_signal_latches), re-raised only after FLOW_SAMPLER_REASSERT_INTERVAL (default 15m); replica-safe through a FOR UPDATE SKIP LOCKED claim in the same transaction as the outbox rows. The get_* / REST commands keep ADR-0037's per-call semantics; callers that only read may move to the peek queries."
---

# 0057. wes-work-planning raises its flow alarms itself (owner-side sampler, edge-triggered)

Date: 2026-12-06

## Status

Accepted. Builds on [ADR-0003](./0003-flow-balancing-as-domain-service.md),
[ADR-0014](./0014-transactional-outbox.md),
[ADR-0037](./0037-mcp-annotations-for-event-raising-tools.md) and
[ADR-0055](./0055-cqs-peek-query-tools.md). It changes none of their
commands, tools or routes.

## Context

`BacklogThresholdBreached`, `PathThrottled` and `LaborReassignmentFlagged` are
this context's flow alarms. Until now only two commands raised them:
`SampleBacklog` (REST `GET /paths/{pathId}/telemetry`, MCP
`get_backlog_telemetry`) and `RebalanceDecision` (REST
`POST /paths/{pathId}/rebalance-decisions`, MCP
`get_rebalance_recommendation`). This service has no scheduler of its own.
In practice the warehouse-ops-agent's deterministic polling (its ADR 0040)
drove the events, and exception-management opens exceptions from
`BacklogThresholdBreached`.

This has three problems:

- **Ownership.** The work pools are the source of the backlog, so this
  context owns the alarm. Whether a breach is announced should not depend on
  another service's poll loop. If the agent stops polling, or moves to the
  side-effect-free `peek_*` queries (ADR-0055), the alarms stop fleet-wide.
- **Volume.** ADR-0037 records the current semantics: *every qualifying call
  publishes again*. A breach that lasts an hour under a 30-second poll
  publishes about 120 identical events.
- **CQS.** A caller that only wants to look should not have to send a signal.

ADR-0003 chose a domain service evaluated on read over a scheduled sweep, so
that answers carry no staleness. That choice still holds for the answers:
the commands and the peek queries evaluate on read, unchanged. This record
adds a schedule only for *announcing* the alarm. It reuses the same rule, so
nothing about the decision moves into a job.

## Decision

### 1. An owner-side sampler in `cmd/wes`

`cmd/wes` already owns the pools, the outbox and the relay, so it runs the
sampler. Every replica runs one. There is no separate worker Deployment.

The sampler is the inbound adapter `schedule.FlowSampler`. It runs one
`usecases.SampleFlowSignals` pass at start and then one every
`FLOW_SAMPLER_INTERVAL` (default `30s`). `0` turns it off.

A pass walks every path that has a work pool (`ports.WorkPoolPaths`) in id
order. Pools are keyed by path *instance*, such as `pick-zone-a`, so the pass
skips any path whose *family* the catalogue no longer recognises (deactivated
in the Kafka-sourced catalogue).

For each path, the pass reads the pool through the same projection as
`SampleBacklog`, `RebalanceDecision` and their peek queries
(`backlogSnapshotOf`, `rebalanceActionOf`, ADR-0055), so the sampler and the
commands cannot disagree on what a breach is.

### 2. Edge-triggered, with an optional reassert window

The domain package `flowsignal` holds one `PathLatches` per path, with one
latch per signal. A latch records whether the condition is raised and when
it was last raised.

- **Rising edge** (off → on): raise the event.
- **Sustained** (on → on): raise nothing. The exception is when
  `FLOW_SAMPLER_REASSERT_INTERVAL` (default `15m`) has elapsed since the last
  raise; then raise again and restart the window. `0` means rising edge only.
- **Cleared** (on → off): re-arm the latch, so the next breach raises again.

The reassert window lets exception-management, which opens or touches an
exception per signal, re-open an exception a human resolved while the breach
persisted. It also bounds a sustained breach to 4 events per hour per signal,
instead of 120.

This is a deliberate change from ADR-0037's per-evaluation semantics, but
only for the sampler. **The commands keep ADR-0037 unchanged:** every
qualifying `get_*` / REST call still publishes. The commands do not read or
move the latches.

### 3. Replica-safe and atomic

The guard is the one the outbox relay uses (ADR-0014): a row claim with
`SELECT ... FOR UPDATE SKIP LOCKED` inside the unit of work. Per path, one
transaction does all of the following:

1. Claim the path's `flow_signal_latches` row with `FOR UPDATE SKIP LOCKED`.
   A replica that cannot lock the row skips the path.
2. Skip the path if it was sampled less than half an interval ago
   (`sampled_at`). This bounds samples per interval however many replicas
   tick.
3. Read the pool, observe, and insert the raised events into the outbox.
4. Save the latches.

So a latch moves only when its events commit. Two replicas never emit the
same edge twice, and a failed publish rolls back and is retried on the next
tick rather than lost.

A first-seen path's row is created outside the transaction and committed
before the claim. Inserting it inside the transaction would make a second
replica's claim wait on the holder's uncommitted update. A testcontainers
test pins both properties:

- a refused claim returns without waiting;
- two replicas ticking concurrently for ten intervals commit each edge to the
  outbox exactly once.

No advisory lock or leader election is added. Per-path row claims spread the
work across replicas and need no lease renewal. A replica that dies mid-path
releases its lock with its connection.

### 4. Shutdown

`gracefulShutdown` stops the sampler first, right after readiness flips. No
new pass starts, and the path in flight finishes on a context detached from
the pass. That context is bounded by `FlowSamplePathTimeout` (5 s). The
sampler stops before the relay's final pass, so an alarm committed during
the drain is still published.

### 5. Callers' reads may move to the peek queries

With the owner raising the alarms, a caller that only needs to *read*
backlog or rebalance state should use `peek_backlog_telemetry` /
`peek_rebalance_recommendation`, or the A2A `flow_status` skill (ADR-0055,
ADR-0056). In particular, warehouse-ops-agent's deterministic client may
swap its `get_*` calls for `peek_*` once this sampler is deployed with a
non-zero interval. The alarms then come from their owner only, once per
edge. The `get_*` tools and REST commands remain for callers that are
accountable for raising the signal on demand.

## Configuration

| Env (`cmd/wes`) | Chart value | Default | Meaning |
|---|---|---|---|
| `FLOW_SAMPLER_INTERVAL` | `config.flowSamplerInterval` | `30s` | Time between passes; `0` = sampler off |
| `FLOW_SAMPLER_REASSERT_INTERVAL` | `config.flowSamplerReassertInterval` | `15m` | Re-raise a still-active signal after this long; `0` = rising edge only |

A malformed or negative value falls back to the default, like the other
tuning knobs, so a typo never fails the boot.

## Consequences

- The flow alarms no longer depend on an external poller. Their volume
  drops from one per poll to one per edge (plus the reassert heartbeat).
- New table `flow_signal_latches` (migration 0020): one small row per pooled
  path. It is not swept. A retired path's row is a few bytes and is reused if
  the path returns.
- New OTel counters:
  - `wes.flow_sampler.signals_raised` {`path.id`, `signal`}
  - `wes.flow_sampler.path_failures`
- New logs: `flow sample pass raised signals` (INFO), `flow sample pass had
  failures` (WARN), `flow sampler configured` / `flow sampler disabled` at
  boot.
- While callers still use the `get_*` commands, an alarm can be published
  twice: once by the sampler on the edge and once per caller call. Consumers
  already dedupe or "open-or-touch", so this is harmless. It ends when the
  callers move to the peek queries (section 5).
- The AsyncAPI descriptions of the three events name both producers.

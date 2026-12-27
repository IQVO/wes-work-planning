---
id: 0063-count-work
slug: /adr/0063-count-work
title: 0063. Count tasks are released as COUNT work
sidebar_label: 0063. Count work
description: ADR 0063 — with COUNT_MODE=kafka, inventory-storage's CountTaskRaised becomes one work unit on the COUNT path, released with a count object; off by default.
---

# 0063. Count tasks are released as COUNT work

## Status

Accepted (2026-12-27). Follows the pattern of [ADR 0042](./0042-pick-face-replenishment-work.md).

## Context

inventory-storage (its ADR 0063) raises count tasks and publishes
`CountTaskRaised` and `CountTaskCompleted` on `warehouse.inventory.events`.
Nothing turns a task into floor work.

## Decision

1. `COUNT_MODE=off|kafka`, default `off`. `off` starts no consumer. `kafka`
   needs `COUNT_CONSUMER_GROUP`; any other value fails the boot.
2. `CountTaskRaised` plans one unit `count-<count_task_id>` on the path `COUNT`,
   reference = task id, CPT = `due_at`, site = `site_code`. The `COUNT` path must
   be in the process-path catalogue; otherwise the event is dead-lettered.
3. `WorkReleased.data.count` is `{count_task_id, bin, sku?, reason}`. No expected
   quantity is carried, so `blind` is not forwarded. `reason` is passed through
   as received.
4. `CountTaskCompleted` cancels the unit while it is still `Pending` (the bin was
   counted some other way). A released unit is left to run.
5. Both events are claimed by CloudEvents id in the same transaction as their
   effect (ADR 0028).

## Consequences

- Turn the mode on only after fulfillment-execution has its `COUNT` task and the
  `COUNT` path is declared.
- A new consumer group reads the topic from the beginning.
- Completion of released count work arrives as `TaskCompleted` with the work
  unit id, as for any other work.
- inventory-storage publishes no cancellation event today, so none is consumed.
- Migration 0023 adds the `count_*` columns; its down migration deletes `COUNT`
  units.

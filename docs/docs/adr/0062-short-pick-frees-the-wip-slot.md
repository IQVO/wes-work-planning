---
id: 0062-short-pick-frees-the-wip-slot
slug: /adr/0062-short-pick-frees-the-wip-slot
title: 0062. A reported short pick frees the work unit's WIP slot
sidebar_label: 0062. Short pick frees WIP
description: ADR 0062 — PickShortReported ends the released work unit of that order line in the terminal state Shorted and frees its WIP slot; it is not counted as completed work.
---

# 0062. A reported short pick frees the work unit's WIP slot

## Status

Accepted (2026-12-26).

## Context

fulfillment-execution (its ADR 0080) ends a pick it cannot execute in full in
the status `SHORTED` and publishes `PickShortReported` instead of
`TaskCompleted`. Without a completion the work unit stays `Released` and holds
its WIP slot for good.

The event names no work unit: it carries `task_id`, and `order_ref` and
`line_no` only when fulfillment-execution knows them.

## Decision

1. The fulfillment consumer also handles
   `com.warehouse.wes.fulfillment-execution.task.PickShortReported`, with the
   processed-event mark in the same transaction (ADR 0028).
2. The work unit is the single `Released` pick unit (no work kind, `CASE_PICK`
   or `EACH_PICK`) with reference `order_ref` and line `line_no`.
3. It ends in the new terminal state `Shorted` and its pool entry is completed,
   which frees the slot. No `WorkUnitCompleted` is published, so a short is not
   counted as throughput.
4. No match, or more than one, is a logged and processed skip. Freeing the
   wrong slot is worse than leaving one held.
5. A later completion of a `Shorted` unit is treated as already completed.

## Consequences

- An event without `order_ref` or `line_no` (transfer picks, older tasks) frees
  nothing. The slot is released by hand with
  `POST /work-units/{id}/completions`. Closing this needs `work_unit_id` on the
  producer's event.
- Re-releasing the line is still manual; this context plans no new work for it.
- `Shorted` is new response enum growth on work unit state.
- Migration 0022 adds `work_units.shorted_at`; its down migration turns shorted
  units into completed ones.

## Amendment (2026-12-27): match by `work_unit_id` first

fulfillment-execution now sends the optional `work_unit_id` on
`PickShortReported`. This replaces decisions 2 and 4 where they differ.

- A `work_unit_id` that names a unit of this context is authoritative. The unit
  is shorted when it is `Released` and is a pick (no work kind, `CASE_PICK`,
  `EACH_PICK` or `TRANSFER_PICK`). Otherwise the event is a logged, processed
  skip, with no fallback: the order line's unit is not the one reported.
- Without the field, or when it names no unit here, the order line match of
  decision 2 applies unchanged.
- Transfer picks, which carry no order line, now free their slot when the
  producer sends the id.

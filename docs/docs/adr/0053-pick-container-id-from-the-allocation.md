---
id: 0053-pick-container-id-from-the-allocation
slug: /adr/0053-pick-container-id-from-the-allocation
title: "0053. A single-tote order line carries its container id to the task (opt-in PICK_SOURCE_MODE)"
sidebar_label: "53. Pick container id from the allocation"
sidebar_position: 53
description: "ADR 0053: with PICK_SOURCE_MODE=allocation, an order line whose OrderAllocated carries exactly one allocation becomes an EACH pick plan sourced from it (from_bin = the allocation's bin) and WorkReleased.data.pick gains the optional container_id. Default slotplan is today's behaviour."
---

# 0053. A single-tote order line carries its container id to the task

Date: 2026-12-04

## Status

Accepted. Extends [ADR 0048](./0048-site-and-forward-pick-face-on-released-work.md) (its
"Phase 2": propagate the reserved bin). Part of wave W0.3a of the network-and-WCS campaign;
follows order-management ADR 0058. Implemented on `develop` (status updated 2026-12-18 from Proposed; see commit 972d218).

## Context

The WCS transport path (fulfillment-execution, wave 05b) engages only where a pick names the
container to retrieve and a source bin that is an `AutomatedStorage` slot. inventory-storage
already knows both (ADR 0054: every reservation allocation carries `binId` and
`containerId`); order-management ADR 0058 now forwards them, behind its
`ALLOCATION_DETAIL_MODE`, as optional `lines[].allocations[{bin_id, container_id?,
quantity}]` on `OrderAllocated` / `OrderPartiallyAllocated`.

Today an order-driven work unit carries **no pick plan at all**: the event states no line
quantity, so `ApplyOrderAllocated` enqueues a plan-less unit (ADR 0048 measured 100 % of
order-driven PICK work released without `from_bin`; the slot-plan face is derived only for a
unit that already has a plan, i.e. the REST path). An allocation states the quantity, so for
the first time the plan can be built from the event.

## Decision

1. **Consume the allocations.** `orderAllocatedData.lines[].allocations` is decoded (absent =
   none) and passed to `ApplyOrderAllocated` as `OrderAllocatedLine.Allocations`.
2. **`PICK_SOURCE_MODE`** (read by `cmd/wes` only, boot error on an unknown value):
   - `slotplan` (default): today's behaviour. The allocations are ignored, the unit stays
     plan-less, `WorkReleased` is byte-identical.
   - `allocation`: a line on the canonical `PICK` path with **exactly one** allocation gets an
     `EACH` pick plan `{sku, quantity = allocation.quantity, from_bin = allocation.bin_id,
     container_id = allocation.container_id}`. A line with several allocations (a split over
     totes or bins, the phase 2 product decision) or none keeps today's plan-less unit and
     counts `pick_allocation_split_total` / `pick_allocation_missing_total`. It never fails
     the event: a non-`PICK` path, a malformed container id or any other doubt degrades to the
     legacy unit. The REST enqueue path is unchanged (a caller-given `fromBin` still wins).
3. **`PickPlan.ContainerID`**, persisted as `work_units.pick_container_id TEXT NOT NULL
   DEFAULT ''` (migration `0019`, additive; `''` = none, the convention of the other pick
   columns), validated like an LPN (1-64 of `[A-Za-z0-9._-]`).
4. **`WorkReleased.data.pick.container_id`**: additive, OPTIONAL, omitted when the plan names
   none, so every payload without one is byte-identical. `apis/asyncapi.yaml` documents it
   (not a breaking change); fulfillment-execution decodes it in its own wave.
5. The pinned order-management spec is refreshed from its develop; its consumer-contract test
   is unchanged for the two types this consumer declares and gains a check that the pinned
   spec documents the member read.

## Consequences

- With the mode on and order-management's `ALLOCATION_DETAIL_MODE=on`, a single-tote line is
  released as a pick naming its bin and tote; the announced PICK placement becomes the
  allocation's bin (an AutomatedStorage slot where stock sits in an AS/RS), changing where a
  picker is sent: opt-in per deployment.
- A multi-tote line engages no container path until phase 2 (one unit per allocation, an id
  scheme change).
- Pins of this repo's `apis/asyncapi.yaml` in fulfillment-execution, exception-management,
  network-fulfillment and order-management go stale until refreshed.
- Rollback: set `PICK_SOURCE_MODE=slotplan`; units already enqueued keep their plan.

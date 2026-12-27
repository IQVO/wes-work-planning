---
id: 0061-replenishment-priority-raised
title: "ADR-0061: Raise the priority of pending replenishment work"
---

# ADR-0061: Raise the priority of pending replenishment work

## Status

Accepted

## Context

pick-face-replenishment keeps one open request per pick face. When a face with an
open NORMAL request runs empty it now publishes `ReplenishmentPriorityRaised`
(its ADR 0019). The work unit planned from that request (ADR-0042) still carries
the NORMAL cutoff, eight hours out, so it waits behind routine work.

## Decision

The replenishment consumer also handles
`com.warehouse.wms.pick-face-replenishment.replenishment.ReplenishmentPriorityRaised`
(`ApplyReplenishmentPriorityRaised`):

- The unit `replenish-<request_id>` must still be `Pending`. It becomes `URGENT`
  and its CPT becomes `min(current CPT, event time + REPLENISHMENT_URGENT_CPT_HORIZON)`.
  The pool entry moves with it. A CPT never moves later.
- An unknown request, a released, completed or cancelled unit, and a unit that is
  already urgent and no later are left unchanged.
- The CloudEvents `id` is claimed in the same transaction as the effect. A blank
  request id, a priority other than `URGENT` or a missing `time` is dead-lettered.
- No event is published. `WorkReleased.data.replenishment.priority` carries
  `URGENT` when the unit is released.

The event is keyed by the request id like `ReplenishmentRequested`, so it arrives
after the request on the same partition.

## Consequences

- No new flag, group, topic or migration. The producer only publishes the event
  with `REPLENISHMENT_ESCALATION=on`.
- A REPLENISH task already released keeps its cutoff in fulfillment-execution.
- Work-driven replenishment (quantities for released picks) is not part of this
  decision; it waits for reservations to move with the stock.

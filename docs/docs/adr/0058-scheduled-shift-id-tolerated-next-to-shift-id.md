---
id: 0058-scheduled-shift-id-tolerated-next-to-shift-id
slug: /adr/0058-scheduled-shift-id-tolerated-next-to-shift-id
title: "0058. The optional scheduled_shift_id is tolerated next to the legacy shift_id on the consumed ShiftPlanCommitted"
sidebar_label: "58. scheduled_shift_id next to shift_id"
sidebar_position: 58
description: "ADR 0058: workforce-scheduling mints scheduled_shift_id (a UUIDv7 string) for every scheduled shift and the fleet adds it, optional and additive, next to every shift_id. This context only ever consumes one shift id, on workforce-management's ShiftPlanCommitted, and neither stores nor forwards it (the LaborPlanObserved view is keyed by path_id). So the adoption is tolerance: the field is mirrored as optional in apis/asyncapi.yaml, decoded raw so no shape of it can stop a message the legacy fields accept, and pinned by contract tests next to the producer's pinned examples. shift_id stays; retirement and a join by the new key are recorded follow-ups."
---

# 0058. The optional scheduled_shift_id is tolerated next to the legacy shift_id on the consumed ShiftPlanCommitted

Date: 2026-12-24

## Status

Accepted. Builds on [ADR-0006](./0006-labor-plan-view-not-shift-plan.md) (the
view that projects workforce-management's `ShiftPlanCommitted`),
[ADR-0027](./0027-cloudevents-mandatory-event-envelope.md) (CloudEvents is the
mandatory envelope) and
[ADR-0049](./0049-charge-forecast-and-shift-plan-move-to-warehouse-planning.md)
(the shift plan, and with it every shift key this context published, moved to
warehouse-planning). It changes no route, tool, event or table.

## Context

The `workforce-scheduling` context mints `scheduled_shift_id` (a UUIDv7
string, opaque, immutable) when a scheduled shift is created. The fleet adds
it, optional and additive, next to every contract that carries the legacy
`shift_id`: producers fill both while the legacy value is accepted, consumers
prefer the new key and fall back, and retiring `shift_id` is a later decision
per repository. warehouse-planning's `LabourPlanCommitted` already carries it.

This context is a consumer of one shift id only. Where a shift id enters,
rests, flows and leaves (every place in the code, specs and docs):

| Where | What happens | Class |
|---|---|---|
| `warehouse.workforce.events` `ShiftPlanCommitted`, `data.shift_id` (`internal/adapters/inbound/kafka/consumer_events.go`, `shiftPlanCommittedData.ShiftId`; decoded by `env.DataAs` in `consumer_handlers.go` `handleWorkforceEvent`) | enters | decoded and dropped |
| `ObserveLaborPlanRequest` (`internal/application/usecases/observe_labor_plan.go`) | carries `PathId`, heads, rate, hours, `ObservedAt`; no shift field | does not flow |
| `LaborPlanObserved` (`internal/domain/laborview`), `labor_plan_view` table, `GET /paths/{pathId}/labor-plan-view` | keyed by `path_id`; no shift column, no shift in the response | not stored, not exposed |
| REST (`apis/openapi.yaml`), MCP, A2A | no argument or field named a shift id; the only mention is prose about warehouse-planning's `PUT /labour-plans/{site_id}/{shift_id}/{path_id}` (openapi.yaml, `Shift Plan` tag) | none |
| Events published, analytics, logs, metrics | none carries or labels a shift id; the consumer logs the CloudEvents `id` and `type`, never `data` | none |
| `apis/asyncapi.yaml` `WorkforceShiftPlanCommitted` example and `WorkforceShiftPlanCommittedEvent.data` | the read-only mirror of the producer's message | contract |
| `docs/docs/api/events.md`, `docs/docs/ecosystem/integration-events.md`, `README.md`, ADR-0006 | prose and examples of the same message | display |

Nothing in this context is a key by shift id. There is no dedupe, identity or
join on it: the view is one row per `path_id` and the dedupe is the
CloudEvents `id`.

## Decision

1. **Mirror the key as optional.** `apis/asyncapi.yaml`'s
   `WorkforceShiftPlanCommittedEvent` gains `scheduled_shift_id` (string,
   never in `required`, with a description) and a second example that names
   it next to `shift_id`. Additive for `spec-breaking`. The mirror says what
   the consumer does with it: nothing.
2. **Tolerate, do not store, do not forward.** `shiftPlanCommittedData` gains
   `ScheduledShiftId json.RawMessage` (`omitempty`). The rule of this
   context, in the order it applies:
   - Absent, present, equal to `shift_id`, an empty string, `null`, a number,
     a boolean, an object or an array: the message is handled exactly as the
     legacy fields alone are handled. The field is kept **raw** on purpose: a
     `string` field would fail the whole `DataAs` on any other JSON type, the
     handler would retry and then dead-letter a message the legacy fields
     accept. This context's policy is that an optional field never poisons a
     message; the contract tests make that a pinned behaviour.
   - Whatever the legacy fields reject (a non-numeric `planned_heads`, an
     unknown `path_id`, a broken envelope) is still rejected, with or without
     the new key.
   - Because the legacy `shift_id` is neither stored nor forwarded, the new
     key is neither. No migration, no column, no event field.
   - Optional-field rules for anything marshalled from the struct (tests build
     events with it): omitted when empty, never `null`, never `""`; a
     legacy-only message marshals byte for byte as before
     (`testdata/workforce_ShiftPlanCommitted_legacy.golden.json`).
3. **Refresh the pin.** `testdata/workforce-management.asyncapi.yaml` is
   copied verbatim from IQVO/workforce-management `develop` (f9d5600) and
   `testdata/fulfillment-execution.asyncapi.yaml` from IQVO/fulfillment-execution
   `develop` (e401f5f), so `pinned_contract_gate.py` passes again. At those
   commits no `ShiftPlanCommitted` example carries `scheduled_shift_id` yet.
4. **Pin both fields during the window.** `consumer_contract_workforce_scheduled_shift_test.go`
   walks every producer example in the pinned copy: an example that carries
   the new key must carry the legacy one too (the window fills both), and
   every example is handled to the same view whatever shape the new key takes.
   It also pins that this context's own mirror keeps the key optional, with a
   description and an example. The day the producer documents the key, nothing
   in the test changes.

## Not decided here (recorded follow-ups)

- **A join by `scheduled_shift_id` would be preferred** wherever a copy fed by
  workforce-scheduling's events (`ShiftScheduled`) is joined to a shift id
  taken from another producer. This context holds no such copy and no such
  join, so there is nothing to change. If one appears (for example a shift
  window used to bound the labor-plan view), join by `scheduled_shift_id`
  when both sides carry it and fall back to `(site, shift_id)`; that needs a
  contract that carries both on the same message, which workforce-management's
  `ShiftPlanCommitted` does not yet document.
- **Retiring `shift_id`** from the mirror and the decoder is a later decision,
  after every producer of the message has retired it. Nothing here stops it:
  the decoder would simply stop listing it.
- **Carrying the key into `LaborPlanObserved`** (a column and a response field)
  is possible once a reader needs the shift of an observed plan; it is not
  needed by any reader today and would make this context store a value it
  never stored.
- After this change merges, the pin of this repository's own
  `apis/asyncapi.yaml` (`testdata/wes-work-planning.asyncapi.yaml`, used by the
  analytics contract test) differs from `develop` until the next pin refresh.

## Consequences

- No behaviour changes for any message the producer sends today. A message
  that names the scheduled shift is projected exactly as before.
- A producer that sends a wrong-typed `scheduled_shift_id` is not penalised:
  the plan is projected and the bad key is ignored. The cost is that this
  context does not report the producer's mistake; the producer's own contract
  tests are where that belongs.
- The raw field is unused by production code, like the legacy `ShiftId`; it
  exists to document the contract in the decoder and to keep the tolerance
  testable.

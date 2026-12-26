---
id: 0058-scheduled-shift-id-tolerated-next-to-shift-id
slug: /adr/0058-scheduled-shift-id-tolerated-next-to-shift-id
title: "0058. The optional scheduled_shift_id is tolerated next to the legacy shift_id on the consumed ShiftPlanCommitted"
sidebar_label: "58. scheduled_shift_id next to shift_id"
sidebar_position: 58
description: "ADR 0058: workforce-scheduling mints scheduled_shift_id (a UUIDv7 string) for every scheduled shift and the fleet adds it, optional and additive, next to every shift_id. This context only ever consumes one shift id, on workforce-management's ShiftPlanCommitted, and neither stores nor forwards it (the LaborPlanObserved view is keyed by path_id). So the adoption is tolerance: the key is mirrored as optional in apis/asyncapi.yaml, decoded without copying so no JSON value of it can stop a message the legacy fields accept (only the envelope's nesting limit applies, as for any key), and pinned by contract tests next to the producer's pinned examples. shift_id stays; retirement, a join by the new key and the merge-window pin refreshes are recorded follow-ups."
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
| Events published, analytics, logs, metrics | no event, analytics message or metric carries or labels a shift id. On an accepted message the consumer logs nothing of `data`. On the failure path (a message the legacy fields reject) the DataAs error carries the whole `data` text and dispatch logs it before the dead-letter publish (CR/LF stripped by the sanitiser), key included, as it does for any unknown key | none / pre-existing |
| `apis/asyncapi.yaml` `WorkforceShiftPlanCommitted` example and `WorkforceShiftPlanCommittedEvent.data` | the read-only mirror of the producer's message | contract |
| `docs/docs/api/events.md`, `docs/docs/ecosystem/integration-events.md`, `README.md`, ADR-0006 | prose and examples of the same message | display |

Nothing in this context is a key by shift id. There is no dedupe, identity or
join on it: the view is one row per `path_id` and the dedupe is the
CloudEvents `id`.

## Decision

1. **Mirror the key as optional.** `apis/asyncapi.yaml`'s
   `WorkforceShiftPlanCommittedEvent` gains `scheduled_shift_id` (string,
   `minLength: 1`, never in `required`, with a property-level example and a
   description that states the producer rule, omitted and never null, never
   empty, and the tolerance below) and a second example that names it next to
   `shift_id`. Additive for `spec-breaking`. The mirror says what the
   consumer does with it: nothing.
2. **Tolerate, do not store, do not forward.** `shiftPlanCommittedData` gains
   `ScheduledShiftId seenJSON` (`omitzero`), a type whose `UnmarshalJSON`
   accepts any JSON value and records only that the key was present. The rule
   of this context, in the order it applies:
   - Absent, present, equal to `shift_id`, an empty string, `null`, a number,
     a boolean, an object or an array: the message is handled exactly as the
     legacy fields alone are handled. A `string` field would fail the whole
     `DataAs` on any other JSON type, the handler would retry and then
     dead-letter a message the legacy fields accept; this context's policy is
     that an optional field never poisons a message, and the contract tests
     pin that.
   - The bound of that tolerance is the envelope's, not the key's: a document
     nested beyond `encoding/json`'s 10000 levels is refused at the envelope
     and dead-lettered at once, exactly as it was before this change and as it
     is for any unknown key (a test pins that the key and an unknown key behave
     alike). The key adds no new way to be rejected.
   - Whatever the legacy fields reject (a non-numeric `planned_heads`, an
     unknown `path_id`, a broken envelope) is still rejected, with or without
     the new key.
   - Because the legacy `shift_id` is neither stored nor forwarded, the new
     key is neither. No migration, no column, no event field, and the dedupe
     key stays the CloudEvents `id`.
   - Optional-field rules for anything marshalled from the struct (tests build
     events with it): omitted when absent, never `null`, never `""`; a
     legacy-only message marshals byte for byte as before
     (`testdata/workforce_ShiftPlanCommitted_legacy.golden.json`).
   - **Cost.** A `json.RawMessage` field would copy the value (a 1 MB key is a
     1 MB allocation per message, bounded by the message size); an unknown key
     costs nothing. The field is declared only to document the key and keep the
     tolerance testable, so its type keeps nothing: a megabyte key allocates
     nothing proportional (a test pins it).
3. **Refresh the pin.** `testdata/workforce-management.asyncapi.yaml` equals
   IQVO/workforce-management develop's `apis/asyncapi.yaml` (last changed
   276410f) and `testdata/fulfillment-execution.asyncapi.yaml` equals
   IQVO/fulfillment-execution develop's (last changed 587859c), both copied
   verbatim, so `pinned_contract_gate.py` passes again. In that
   workforce-management file no `ShiftPlanCommitted` example or schema carries
   `scheduled_shift_id` yet.
   The fulfillment-execution copy now also documents
   `warehouse.equipment-management.events` (its own consumption of
   equipment-management); this context subscribes to none of it, so those three
   messages are deliberately ignored, and a test pins the list and runs the
   producer's examples through the fulfillment handler.
   The copy also documents `TaskLeaseReleased` on
   `warehouse.fulfillment.events` (a leased task returned to the pool because its
   equipment left the station); this context acts only on `TaskCompleted`, which
   did not change, so that message is deliberately ignored too, and a test runs
   the producer's example through the real decoder and handler.
4. **Pin both fields during the window.**
   `consumer_contract_workforce_scheduled_shift_test.go` holds two separate
   checks. (a) *Well-formed*: when the producer's pinned `ShiftPlanCommittedEvent`
   schema declares the key it must be a string, `minLength` at least 1 and not
   required, and every producer example that names it must also carry the
   legacy `shift_id` and show a UUIDv7 string different from it; while the
   producer carries it nowhere the test says `VACUOUS` in `-v` output instead
   of passing silently. (b) *Tolerance*: every producer example is handled to
   the legacy-only view whatever shape the key takes (null, empty, number,
   boolean, object, array, equal to `shift_id`, UUIDv7), plus a matrix over
   shape x position x legacy variant, a dispatch-level dead-letter check and a
   differential fuzz target. The own mirror is pinned the same way (schema,
   example, legacy `required` list, wording). The day the producer documents
   the key, (a) starts guarding it with no edit.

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
- **Merge-window pin refreshes.** `apis/asyncapi.yaml` changes here, and
  `pinned-contracts` is a required gate that also runs on pushes to `develop`,
  so five verbatim copies go stale the moment this merges: this repository's
  own `internal/adapters/inbound/kafka/testdata/wes-work-planning.asyncapi.yaml`
  (not refreshed on this branch on purpose: the gate compares it with
  `develop`), and the pins of `apis/asyncapi.yaml` in exception-management,
  fulfillment-execution, network-fulfillment and order-management. They are
  refreshed in the same merge window by one chore PR per repository (copy,
  `cmp` with develop, run the gate), here before any other PR is merged.
  Scheduling them is outside this change.
  *Done for this repository's own pin:* `testdata/wes-work-planning.asyncapi.yaml`
  now equals `apis/asyncapi.yaml` on `develop` at the merge of this ADR
  (0b93909), copied verbatim and compared with `cmp`; it carries the optional
  `scheduled_shift_id` in the `ShiftPlanCommitted` mirror and the
  `workforceShiftPlanCommittedScheduledShift` example. The pins in the four
  other repositories are theirs to refresh.

## Consequences

- No behaviour changes for any message the producer sends today. A message
  that names the scheduled shift is projected exactly as before.
- A producer that sends a wrong-typed `scheduled_shift_id` is not penalised:
  the plan is projected and the bad key is ignored. The cost is that this
  context does not report the producer's mistake; the producer's own contract
  tests are where that belongs.
- The field is unused by production code, like the legacy `ShiftId`; it exists
  to document the contract in the decoder and to keep the tolerance testable.
  Retiring or renaming it changes no behaviour.
- On the failure path the key's text may be logged with the rest of `data`
  (CR/LF stripped), as for any unknown key; nothing new is logged on an
  accepted message.

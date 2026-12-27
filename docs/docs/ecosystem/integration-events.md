---
id: integration-events
title: Integration events
sidebar_label: Integration events
sidebar_position: 2
description: Every Kafka topic this service publishes to and consumes from, with real payloads, configuration and idempotency behaviour.
---

# Integration events

Every `warehouse-systems` service shares **one Kafka broker** — the
in-cluster Kafka release in the `warehouse` k3s cluster, reachable from the
host at `localhost:9092`. This service does not run its own; its
`docker-compose.yml` runs Postgres only.

Client library: `github.com/segmentio/kafka-go` (pure Go, no cgo).

## The envelope: CloudEvents 1.0, mandatory

Every message on every topic — integration and analytics, produced and
consumed — is a **CloudEvents 1.0** event in structured content mode
([ADR-0027](../adr/0027-cloudevents-mandatory-event-envelope.md), a
fleet-wide rule). There is no flat envelope, no dual-write/dual-read and no
envelope toggle.

```json
{
  "specversion": "1.0",
  "id": "uuid-v4",
  "source": "/warehouse/wes-work-planning",
  "type": "com.warehouse.wes.work-planning.workunit.WorkReleased",
  "subject": "wu-10231",
  "time": "2026-08-21T22:00:00Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:wes-work-planning:events:WorkReleased:v1",
  "data": { }
}
```

- Every attribute above is required. `id` is a UUID v4 minted once per
  domain event and persisted with the outbox row. The Kafka **message key**
  on both topics is the aggregate id (the work unit id for WorkUnit events, the
  path id otherwise) — the same value as `subject` — so one aggregate's events
  share a partition and stay ordered
  ([ADR-0024](../adr/0024-kafka-hash-balancer-partition-affinity.md)). `time`
  is the domain clock.
- `type` = `com.warehouse.<subdomain>.<bounded-context>.<entity>.<EventName>`;
  `dataschema` = `urn:warehouse:<repo>:<events|analytics>:<EventName>:v<N>`.
- Every produced message carries the Kafka header
  `content-type: application/cloudevents+json; charset=UTF-8` next to the W3C
  trace headers.
- Built and validated with `github.com/cloudevents/sdk-go/v2/event` via the
  single helper package `internal/adapters/kafka/cloudevents`; the transport
  is still kafka-go.

## Published

### Topic `warehouse.work-planning.events`

| `type` | `data` | Published when | Consumed by |
|---|---|---|---|
| `com.warehouse.wes.work-planning.workunit.WorkReleased` | `{"path_id","work_unit_id","cpt","ref"}` (+ optional `required_capabilities`, `fragile`, `gift_wrap`, `line_no`) | `ReleaseNextWork` releases a unit | **`fulfillment-execution`** → creates a `Task` |
| `com.warehouse.wes.work-planning.workpool.PathCapacityChanged` | `{"path_id","cutoff_at","remaining_units","known"}` | `SampleBacklog` is called with `cutoffAt` set (ADR-0018) | **`order-management`** — its `kafkapathcapacity` adapter (own per-process consumer group, filters for this one event type) feeds its `ports.PathCapacity` cache, keyed by path and cutoff instant; **`network-fulfillment`** — its `pathcapacitycache` adapter replays the topic from the earliest offset under a process-unique group into an exact `(path_id, cutoff_at)` cache |
| `com.warehouse.wes.work-planning.workpool.PathBacklogObserved` | `{"site_id","path_id","observed_at","version","window_seconds","completed_units","buckets"}` | every `PATH_BACKLOG_INTERVAL` when set, per (site, path); off by default (ADR-0060) |

```json
{
  "specversion": "1.0",
  "id": "1d7e4b90-3c58-4d22-9a6f-8b1c0e5d7a23",
  "source": "/warehouse/wes-work-planning",
  "type": "com.warehouse.wes.work-planning.workunit.WorkReleased",
  "subject": "wu-10231",
  "time": "2026-08-21T22:12:30Z",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:wes-work-planning:events:WorkReleased:v1",
  "data": {
    "path_id": "pick-to-tote",
    "work_unit_id": "wu-10231",
    "cpt": "2026-08-22T02:00:00Z",
    "ref": "order-88421-line-3"
  }
}
```

`PathCapacityChanged` reports this path's currently remaining admission
capacity (its `WorkPool`'s `wipLimit` minus current WIP — always
non-negative under this aggregate's own enforced WIP-limit invariant),
correlated against a CPT cutoff timestamp — not process-path-management's
`cptId` string, which this service has zero dependency on. `known=false`
for a `FlowFed` path (no hard admission ceiling) or a `ReleaseFed` path with
no WIP limit provisioned. See [ADR-0018](../adr/0018-path-capacity-changed.md).

The other six domain events are also written to this topic by the outbound
adapter with a `{"path_id": ...}`-shaped payload, but nothing consumes them
today. `ChargeForecastReceived`, `plan.ShiftPlanCommitted` and
`PathPlanDriftDetected` are retired and no longer published
([ADR-0049](../adr/0049-charge-forecast-and-shift-plan-move-to-warehouse-planning.md)). (Separately, a second publisher also writes
every domain event to `warehouse.wes.analytics` for the analytics data product
— same CloudEvents `type`, `dataschema` `urn:warehouse:wes-work-planning:analytics:<EventName>:v1` — see [ADR-0011](../adr/0011-analytical-data-product.md).) See the [full catalogue](../api/events.md#events-published).

Events leave only through the transactional outbox and its always-on relay;
`KAFKA_BROKERS` is mandatory and there is no log-only publisher
([ADR-0044](../adr/0044-postgres-and-kafka-are-the-only-runtime.md)). The
`ports.EventPublisher` interface stays so the use cases do not know the outbox
exists; the memory double is used by unit tests only.

## Consumed

The consumer is always on (`KAFKA_BROKERS` and `KAFKA_CONSUMER_GROUP` are
mandatory). It reads five topics concurrently, one goroutine each,
under the consumer group `KAFKA_CONSUMER_GROUP` (the chart renders
`wes-work-planning`, shared by every deployed replica). A second process against the shared broker
— a developer's `go run`, the e2e harness — must set a unique value, or the
rebalance hands the single partition to one member and the other consumes
nothing while reporting healthy. A brand-new group starts at the **earliest**
offset (kafka-go's default), so a fresh group replays each topic's retained
history; `processed_events` makes that replay harmless.

Every consumer decodes with `cloudevents.Decode` and dispatches on the
**full** CloudEvents `type` (exact strings below); unknown types are ignored.
A message that fails CloudEvents validation — including the retired flat
envelope — is published raw to `<topic>.dlq` and committed past without
retries (the catalogue and product-classification consumers log WARN and skip
instead). Nothing ever parses a legacy shape.

Three more consumers run in the same process, each with its own group: the
`ProductClassified` consumer when `PRODUCT_CLASSIFICATION_MODE=kafka` (see
[below](#warehouseproduct-masterevents--productclassified)), the pack-level
consumer on the same topic (see
[below](#warehouseproduct-masterevents--pack-levels)) and, with
`PATH_CATALOGUE_SOURCE=kafka`, the catalogue replay of process-path-management's
topic (see
[below](#warehouseprocess-path-managementevents--the-process-path-catalogue)).
The analytics projector (`cmd/wes-projector`) consumes this service's own
`warehouse.wes.analytics` under the group `wes-analytics`.

### `warehouse.workforce.events` — `com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted",
  "source": "/warehouse/workforce-management", "subject": "S1", "time": "...",
  "datacontenttype": "application/json", "dataschema": "...",
  "data": {
    "building_id": "BLD1", "shift_id": "S1", "path_id": "pick-a",
    "planned_heads": 7, "planned_rate": 95.5, "planned_hours": 8
  }
}
```

Projected into `LaborPlanObserved`, keyed by `path_id`, read at
`GET /paths/{pathId}/labor-plan-view`. Workforce publishes **one message per
path line** of its own shift plan, which is why the projection keys on
`path_id` with one row per path.

The message may also carry an optional `scheduled_shift_id` (the UUIDv7 id
workforce-scheduling mints for the shift) next to the legacy `shift_id`
([ADR-0058](../adr/0058-scheduled-shift-id-tolerated-next-to-shift-id.md)).
This context neither reads, stores nor forwards either shift id; it tolerates
the new key in any JSON value the envelope accepts (nesting beyond the
decoder's 10000-level limit is refused at the envelope, as for any key) and
never rejects a plan the legacy fields accept because of it.

This context holds no shift plan of its own since
[ADR-0049](../adr/0049-charge-forecast-and-shift-plan-move-to-warehouse-planning.md),
so the projection is pure: nothing is compared and nothing is published. The
plan and its drift check (`LabourPlanDriftDetected`) are warehouse-planning's.
The deprecated `drift_heads` / `drift_detected_at` columns only read back a
drift recorded before ADR-0049, until the path's next observed plan clears
them. The `path_id` must match the process-path catalogue or the event is
retried and dead-lettered.

### `warehouse.inventory.events` — `com.warehouse.wms.inventory-storage.reservation.StockReserved`, `...ReservationRevoked`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wms.inventory-storage.reservation.StockReserved",
  "source": "/warehouse/inventory-storage", "subject": "...", "time": "...",
  "datacontenttype": "application/json", "dataschema": "...",
  "data": {"sku": "SKU-8891", "quantity": 4, "demand_ref": "order-88421"}
}
```

Both types carry the same `data` shape. `StockReserved` **decrements** the
observed usable count for that SKU; `ReservationRevoked` **increments** it
back. Projected into `UsableInventoryObserved`, keyed by **SKU**, read at
`GET /inventory-view/{sku}`.

Keyed by SKU and not by path deliberately: Inventory reservations are
SKU-scoped, and a SKU-to-path mapping does not exist in the domain.

### `warehouse.inventory.events` — `com.warehouse.wms.inventory-storage.count.CountTaskRaised`, `...CountTaskCompleted` (opt-in, ADR-0063)

Only with `COUNT_MODE=kafka` (default `off`), under `COUNT_CONSUMER_GROUP`.
A raised task plans `count-<count_task_id>` on path `COUNT` with CPT `due_at`;
its `WorkReleased` carries `count {count_task_id, bin, sku?, reason}`. A
completion cancels the unit while it is still Pending. Poison goes to
`warehouse.inventory.events.dlq`. See [ADR-0063](../adr/0063-count-work.md).

### `warehouse.fulfillment.events` — `com.warehouse.wes.fulfillment-execution.task.TaskCompleted`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wes.fulfillment-execution.task.TaskCompleted",
  "source": "/warehouse/fulfillment-execution", "subject": "t-551", "time": "...",
  "datacontenttype": "application/json", "dataschema": "...",
  "data": {"task_id": "t-551", "station_id": "pack-3", "work_unit_id": "wu-10231"}
}
```

`data.work_unit_id` maps to `RecordCompletionRequest.WorkUnitId` and reaches
the **existing** `RecordCompletion` use case — the exact code path
`POST /work-units/{id}/completions` uses — through `ApplyTaskCompleted`, which only
adds the atomic processed-event mark (see Idempotency below).

`work_unit_id` is the completed task's `orderRef`. For a PICK task released by
this service that is a real work unit. For a PACK task fulfillment-execution
created itself during rebin consolidation it is the **order id**, which this
context never planned. `RecordCompletion` then returns `ErrNotFound`, and the
consumer treats that as a deliberate skip: an INFO log with `event_id`,
`work_unit_id`, `task_id` and `task_type` (optional `data.task_type`, read for
logging only), marked processed, and neither retried nor dead-lettered. Any
other error is retried and then dead-lettered.

### `warehouse.fulfillment.events` — `com.warehouse.wes.fulfillment-execution.task.PickShortReported`

A pick the floor could not execute in full (ADR 0062).
`ApplyPickShortReported` ends the unit named by `data.work_unit_id` `Shorted`
and frees its WIP slot. When that field is absent or names no unit planned
here, it takes the single `Released` pick unit with reference `data.order_ref`
and line `data.line_no`. No `WorkUnitCompleted` is published. A named unit that
is not a `Released` pick is not replaced by the order line's one; that case, no
match and more than one match are INFO-logged, processed skips.

### `warehouse.order-management.events` — `com.warehouse.wes.order-management.order.OrderAllocated`, `...OrderPartiallyAllocated`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wes.order-management.order.OrderAllocated",
  "source": "/warehouse/order-management", "subject": "order-1", "time": "...",
  "datacontenttype": "application/json", "dataschema": "...",
  "data": {
    "order_id": "order-1", "promise_date": "2026-08-22T02:00:00Z",
    "lines": [{"line_no": 1, "sku": "SKU-1", "path_id": "pick-a", "gift_wrap": false}]
  }
}
```

`lines[]` may also carry order-management's additive optional
`allocations: [{"bin_id", "container_id"?, "quantity"}]` (its ADR 0058, only
when its `ALLOCATION_DETAIL_MODE=on`). It is decoded always but used only with
`PICK_SOURCE_MODE=allocation` ([ADR-0053](../adr/0053-pick-container-id-from-the-allocation.md)):
a line with exactly one allocation becomes an EACH pick plan (`from_bin` = the
allocation's bin) and its `WorkReleased` carries the optional
`pick.container_id`; a line with several or no allocations keeps today's
plan-less unit (counters `pick_allocation_split_total` /
`pick_allocation_missing_total`). Default `slotplan`: ignored, byte-identical.

Both event types share this identical `data` shape and are handled
identically — both mean "these lines are ready to enqueue". This is the
event-choreography replacement for order-management's former **synchronous**
call to `POST /paths/{pathId}/work-units`: order-management (a new, 6th
bounded context, upstream Customer of this service) now publishes here once
it has allocated stock and locally marked an order line Released.

For each entry in `lines`, `ApplyOrderAllocated` first validates every line's
`path_id` against the process-path catalogue (an unknown path fails the
whole event, which is retried and then dead-lettered), then calls the
**existing** `EnqueueWorkUnit` use case once per line inside one atomic
scope, deriving a **deterministic**
`work_unit_id` as `"{order_id}-line-{line_no}"` and using `promise_date` as
the CPT — so the same order line
always maps to the same work unit, which is a second line of defense against
duplicate enqueues on top of the `processed_events` idempotency guard (see
below): a line already in the pool (`ErrDuplicateEntry`) is skipped as a
benign no-op ([ADR-0031](../adr/0031-order-allocated-choreography.md)).
Each line's `line_no` is also **stored** on the work unit (nullable
`work_units.line_no`) and published as the optional `line_no` on
`WorkReleased`, so a downstream consumer is told the line instead of parsing
the id ([ADR-0036](../adr/0036-work-unit-line-no-on-work-released.md)). A valid
line number is 1 to 2147483647 (the column is a 32-bit `INTEGER`); a larger or
non-positive value on the inbound event is stored as unknown rather than
failing the event.

There is no dedicated reply event back to order-management. The
`WorkUnitCreated` event already published on `warehouse.work-planning.events`
is the enqueue confirmation: for an order line its `data` carries the order id
as `reference` and the line number as `line_no`, next to `path_id` and
`work_unit_id` ([ADR-0041](../adr/0041-work-unit-created-origin.md)), so a
consumer such as order-management can match them instead of parsing the
work-unit id. Both fields
are optional and the event stays `v1`; the analytics stream does not carry
them. `WorkReleased` remains the signal that the unit moved on to active work.

### `warehouse.network-inventory-planning.events` — `com.warehouse.wes.network-inventory-planning.workdemand.WorkDemandReleased`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wes.network-inventory-planning.workdemand.WorkDemandReleased",
  "source": "/warehouse/network-inventory-planning", "subject": "demand-55601", "time": "...",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:network-inventory-planning:events:WorkDemandReleased:v1",
  "data": {
    "demand_id": "demand-55601", "work_kind": "TRANSFER_PICK", "transfer_ref": "TRF-2026-042",
    "path_id": "pick-transfer-a", "site_id": "site-north-1", "cpt": "2026-10-06T23:00:00Z",
    "sku": "SKU-T1", "quantity": 17
  }
}
```

One occurrence is one released **transfer demand leg**. `ApplyWorkDemandReleased`
(ADR-0033) validates `path_id` against the process-path catalogue and
`work_kind` against the declared enum (`TRANSFER_PICK | TRANSFER_DISPATCH |
TRANSFER_ARRIVAL`) before anything is enqueued — an unrecognized value fails
the whole message, which is retried and then dead-lettered. It then calls the
existing `EnqueueWorkUnit` once, under the deterministic `work_unit_id` =
`demand_id` (with `reference` = `demand_id` as the generic operator ref), so
the same demand always maps to the same work unit: a redelivery of the same
CloudEvents `id` is caught by the `processed_events` guard, and a *different*
event carrying a `demand_id` already in a pool is a benign no-op
(`ErrDuplicateEntry`), never a stall. The transfer metadata
(`transfer_ref`, `work_kind`, `site_id`, `quantity`; `sku` already existed)
rides the work unit and reappears as OPTIONAL fields on the published
`WorkReleased` payload. Like the order integration, this is
fire-and-forget: `WorkReleased` is the only signal back.

### `warehouse.slotting-optimization.events` — `com.warehouse.wms.slotting-optimization.slotplan.SlotPlanApproved`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wms.slotting-optimization.slotplan.SlotPlanApproved",
  "source": "/warehouse/slotting-optimization", "subject": "plan-3b0e8d2a-...", "time": "...",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:slotting-optimization:events:SlotPlanApproved:v1",
  "data": {
    "plan_id": "plan-3b0e8d2a-...", "site_id": "SITE-1", "approved_at": "2026-10-08T12:30:00Z",
    "supersedes_plan_id": "plan-8e7d6c5b-...",
    "assignments": [{"sku": "SKU-1", "slot": "WH1-FWD-A01-01-01-A"}],
    "moves": [
      {"sku": "SKU-1", "to_slot": "WH1-FWD-A01-01-01-A", "kind": "Assign"},
      {"sku": "SKU-2", "from_slot": "WH1-FWD-A02-03-01-A", "to_slot": "WH1-FWD-A01-01-02-A", "kind": "Relocate"},
      {"sku": "SKU-3", "from_slot": "WH1-FWD-A01-01-03-A", "kind": "Vacate"}
    ]
  }
}
```

Fleet decision E1 ([ADR-0040](../adr/0040-slot-plan-relocation-work.md)): an
approved slot plan is executed as WES floor work. `ApplySlotPlanApproved`
plans **one RELOCATE work unit per move** (id `<plan_id>-move-<seq>`, seq =
0-based position in `moves`; `assignments` is ignored), sequences a move into
a slot another move of the same plan vacates after that vacate completes, and
lets a newer plan for the same site cancel the older plans' not-yet-released
moves. Only `SlotPlanApproved` is handled; `SlotPlanGenerated` and
`SlotPlanRejected` are ignored. The stream is read under the shared consumer
group with its own `warehouse.slotting-optimization.events.dlq`; a malformed
plan, an unknown move kind or a RELOCATE path whose intake refuses
`SLOT_RELOCATION` is retried and then dead-lettered, and a message only
shutdown interrupted is never dead-lettered.

A released RELOCATE unit's `WorkReleased` carries one optional nested object,
exactly what fulfillment-execution's RELOCATE task decodes (its ADR 0047):

```json
"relocation": {"plan_id": "plan-3b0e8d2a", "move_seq": 1, "kind": "Relocate",
               "sku": "SKU-2", "from_bin": "WH1-FWD-A02-03-01-A", "to_bin": "WH1-FWD-A01-01-02-A"}
```

`move_seq` is always present (`0` included); `from_bin` is absent for
`Assign`, `to_bin` for `Vacate`. RELOCATE work never carries the transfer
fields (`work_kind`, `transfer_ref`). fulfillment-execution's `TaskCompleted`
for that task completes the unit through the existing `ApplyTaskCompleted`,
which admits the moves waiting on it.

### `warehouse.pick-face-replenishment.events` — `ReplenishmentRequested` / `ReplenishmentCancelled` / `ReplenishmentPriorityRaised`

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wms.pick-face-replenishment.replenishment.ReplenishmentRequested",
  "source": "/warehouse/pick-face-replenishment", "subject": "repl-3b0e8d2a-...", "time": "...",
  "datacontenttype": "application/json",
  "dataschema": "urn:warehouse:pick-face-replenishment:events:ReplenishmentRequested:v1",
  "data": {
    "request_id": "repl-3b0e8d2a-...", "site_id": "WH1", "sku": "SKU-1",
    "forward_bin": "WH1-FWD-A01-01-01-A", "source_bin": "WH1-RSV-A07-03-02-B",
    "quantity": 24, "priority": "NORMAL", "policy_min": 10, "policy_max": 60,
    "requested_at": "2026-10-17T09:30:00Z"
  }
}
```

[ADR-0042](../adr/0042-pick-face-replenishment-work.md): consumed always
(`REPLENISHMENT_MODE` is `kafka` or unset; `permissive`/`off` are boot errors), under the stable group
`REPLENISHMENT_CONSUMER_GROUP` shared by every replica. `ApplyReplenishmentRequested`
plans **one REPLENISH work unit per request id** (id `replenish-<request_id>`,
reference = `request_id`, path `REPLENISH`; `source_bin` becomes `from_bin`,
`forward_bin` becomes `to_bin`); a redelivery, or a different event for a planned
request id, is a no-op. CPT = `requested_at` + `REPLENISHMENT_CPT_HORIZON` (8h)
for `NORMAL`, + `REPLENISHMENT_URGENT_CPT_HORIZON` (1h) for `URGENT`, so urgent
requests sit in the front band. `ReplenishmentCancelled` cancels the unit only
while it is still `Pending`; released work runs to completion.
`ReplenishmentPriorityRaised` ([ADR-0061](../adr/0061-replenishment-priority-raised.md))
makes a still-`Pending` unit `URGENT` and moves its CPT to the event `time` +
`REPLENISHMENT_URGENT_CPT_HORIZON`, unless it is already earlier.
`ReplenishmentCompleted` and every unknown type are ignored. Poison goes to
`warehouse.pick-face-replenishment.events.dlq`; a message only shutdown
interrupted is never dead-lettered.

A released REPLENISH unit's `WorkReleased` carries one optional nested object,
exactly what fulfillment-execution's REPLENISH task decodes (its ADR 0050):

```json
"replenishment": {"request_id": "repl-9c2f6b1e-...", "sku": "SKU-2", "from_bin": "WH1-RSV-A07-03-02-B",
                  "to_bin": "WH1-FWD-A01-01-02-A", "quantity": 6, "priority": "URGENT"}
```

All six members are always present. REPLENISH work never carries `relocation`
or the transfer fields.

### `warehouse.material-flow-control.events` — `com.warehouse.wes.material-flow-control.subsystemcapacity.SubsystemCapacityChanged` (opt-in, ADR-0052)

Consumed only when `AUTOMATION_CAPACITY_MODE` is `observe` or `enforce` (default `off`: no consumer, no
group). Group `AUTOMATION_CAPACITY_CONSUMER_GROUP` (stable, shared by every replica). Dispatch on the full
type; the other six material-flow-control types are committed past, never dead-lettered. The producer's
contract is pinned (`contracts/pinned.json`, `testdata/material-flow-control.asyncapi.yaml`); the consumer
contract test is scoped to this one type and never asserts the producer's catalogue size.

| `data` field | Use |
|---|---|
| `subsystem_kind` (`AMR_FLEET`/`ASRS`/`STATION`), `subsystem_id` | the row key of `automation_capacity` and a pool's `automationBindings` |
| `status` (`AVAILABLE`/`DEGRADED`/`UNAVAILABLE`) | `UNAVAILABLE` holds a bound pool |
| `units_total`, `units_available`, `open_work`, `capacity_per_hour` | saturation of an AMR fleet / AS/RS (`open_work > factor × units_available`) |
| `buffer_limit`, `occupied`, `queue_depth` | meaningful only for `STATION` (`queue_depth > factor × max(buffer_limit, 1)`) |
| `measured_at` | last write wins per `(kind, id)`: an older `measured_at` is dropped |

A payload with an unknown kind or status, or a `data` that does not decode, is dead-lettered at once
(`warehouse.material-flow-control.events.dlq`); a transient failure is retried like every consumer here.

### `warehouse.product-master.events` — `ProductClassified`

Type `com.warehouse.wms.product-master.product.ProductClassified`, consumed
only when `PRODUCT_CLASSIFICATION_MODE=kafka`, under the stable group
`PRODUCT_CLASSIFICATION_CONSUMER_GROUP` shared by every replica (a new group
starts at the earliest offset, so the copy fills from history)
([ADR-0035](../adr/0035-product-classification-local-copy.md)).

```json
{
  "specversion": "1.0", "id": "...", "type": "com.warehouse.wms.product-master.product.ProductClassified",
  "source": "/warehouse/product-master", "subject": "SKU-8891", "time": "...",
  "datacontenttype": "application/json", "dataschema": "...",
  "data": {"sku": "SKU-8891", "handling_tags": ["Hazmat", "Fragile"], "dot_hazard_class": 3, "version": 4}
}
```

Each event is a full-state replacement of one SKU's classification at
`version` (`temperature_class` and `dot_hazard_class` optional).
`ObserveProductClassification` claims the CloudEvents `id` and runs a
**version-guarded** upsert into `product_classification_copy` in one
transaction, so an older version never overwrites a newer one. At release
time the `WorkReleased` encoder reads that copy: a `Hazmat` tag adds
`"hazmat"` to `required_capabilities`, a `Fragile` tag sets `fragile: true`;
a SKU absent from the copy adds neither.

Failure behaviour differs from the integration consumer: a non-CloudEvent or
an invalid payload (empty `sku`, `version < 1`, `dot_hazard_class` outside
1..9) is logged at WARN and committed past (no DLQ); any error from the use
case is treated as transient and the **same** message is retried with
backoff (200 ms doubling to 5 s) until it succeeds or the process stops — the
offset is committed only after success.

`cmd/mcp` with `PRODUCT_CLASSIFICATION_MODE=kafka` and a database **reads**
the same table (it never runs this consumer), so `WorkReleased` raised
through MCP carries the same hints.

### `warehouse.product-master.events` — pack levels

Three more types on the same topic feed this context's local copy of
product-master's pack levels, `product_pack_level_copy`, keyed by 14-digit GTIN
([ADR-0045](../adr/0045-pack-aware-work-units.md)). A **separate** consumer
(`PackLevelConsumer`, `internal/adapters/inbound/kafka/pack_level_consumer.go`)
reads them under its own stable group `PACK_VIEW_CONSUMER_GROUP`, which must
differ from `PRODUCT_CLASSIFICATION_CONSUMER_GROUP`: the classification group
has already committed past the pack events and could never replay them, while a
new group starts at the earliest offset so the copy fills from history. It is
always on. Every other type on the topic (`ProductClassified`,
`ProductRegistered`, ...) is committed past untouched.

| Full CloudEvents type | `data` members the consumer reads | Effect on `product_pack_level_copy` |
|---|---|---|
| `com.warehouse.wms.product-master.product.ProductPackLevelDeclared` | `sku`, `level` (`EACH`, `INNER`, `CASE`, `PALLET`), `gtin`, `child_gtin`?, `qty_of_child`?, `units_per_pack` (>= 1), `dims`? (`length_mm`, `width_mm`, `height_mm`, `weight_g`, each >= 1), `is_orderable`, `is_despatch_unit`, `effective_from`, `version` (>= 1) | Inserts the level, or overwrites it only when the incoming `version` is greater; a re-declaration keeps the stored measurement. |
| `com.warehouse.wms.product-master.product.ProductPackLevelRetired` | `sku`, `level`, `gtin`, `effective_to`, `reason`, `version` (>= 1) | End-dates the level (`effective_to`) when the incoming `version` is greater; the GTIN row stays. No row for the GTIN is a no-op. |
| `com.warehouse.wms.product-master.product.ProductPackLevelMeasured` | `sku`, `level`, `gtin`, `dims` (all four members >= 1), `measured_at`, `version` (>= 1) | Stores the measured dimensions in the `measured_*` columns when the incoming `version` is greater. No row for the GTIN is a no-op. |

`ObservePackLevel` claims the CloudEvents `id` in `processed_events` and runs
the version-guarded write in one transaction. The copy is what the SKU's
`CASE` pack facts are read from by `EnqueueWorkUnit`, to verify a CASE pick;
the dimensions used are the measured ones when a measurement exists, else the
declared ones. (The pick-load annotations of a charge bucket and a shift plan
went with those aggregates, ADR-0049.)

Failure behaviour: a message that is not a valid CloudEvent is logged at WARN
and committed past. A handled type whose `data` is undecodable or invalid (a
GTIN that is not 14 digits, a level outside the four, a missing or zero
dimension, `version < 1`, no `effective_from` / `effective_to`) is poison: the
raw message goes to `warehouse.product-master.events.dlq` with the
`x-dlq-source-topic`, `x-dlq-source-partition`, `x-dlq-source-offset`,
`x-dlq-error` and `x-dlq-failed-at` headers and the offset is committed. Any
other error is transient: the **same** message is retried with backoff (200 ms
doubling to 5 s) until it succeeds or the process stops, and the offset is
committed only after success.

### `warehouse.process-path-management.events` — the process-path catalogue

Consumed only when `PATH_CATALOGUE_SOURCE=kafka` (the default `file` source
reads the same catalogue from YAML instead). The
`internal/adapters/outbound/kafkacatalog` consumer replays the topic from the
beginning under its own per-process consumer group — not
`KAFKA_CONSUMER_GROUP` — folding
`com.warehouse.wes.process-path-management.processpath.ProcessPathCreated`,
`...ProcessPathUpdated` and `...ProcessPathDeactivated` into the in-memory `pathcatalog.Catalogue` that
validates every `pathId`
([ADR-0012](../adr/0012-process-path-catalogue-validation.md)). Startup blocks
until the replay has caught up, then the consumer keeps following the topic
live. It is a state-rebuild, not an effect, so it does not use
`processed_events`.

## Idempotency

Kafka is at-least-once, so redelivery is normal, not exceptional. Every
consumer path here is idempotent by construction:

```mermaid
flowchart LR
    M["message arrives"] --> TX["BEGIN (UnitOfWork)"]
    TX --> P{"insert CloudEvents id into<br/>processed_events"}
    P -->|"primary-key collision<br/>(already processed)"| SKIP["skip the effect<br/><b>ack anyway</b>"]
    P -->|"inserted"| APPLY["apply the effect<br/>(projection or use case)"]
    APPLY -->|"ok"| COMMIT["COMMIT mark + effect"] --> ACK["ack"]
    APPLY -->|"error"| RB["ROLLBACK mark + effect"] --> RETRY["retry, 3 attempts in total,<br/>then the topic .dlq"]
```

Source: `internal/application/usecases/apply_integration_event.go`,
`internal/adapters/inbound/kafka/consumer.go`.

The mark and the effect are **one transaction**
([ADR-0028](../adr/0028-processed-event-mark-atomic-with-handling.md)). Before
that record the mark was committed first and on its own, so a failure after it
turned the retry into a silent "already processed" success and lost the event.

- **Postgres**: table `processed_events (event_id TEXT PRIMARY KEY, processed_at
  TIMESTAMPTZ)`, added by its own migration; the `event_id` column holds the
  CloudEvents `id`. The primary-key violation *is* the
  duplicate check — no read-then-write race.
- **In-memory**: a mutex-guarded `map[string]struct{}` with the same semantics, a
  test double only (no binary wires it, [ADR-0044](../adr/0044-postgres-and-kafka-are-the-only-runtime.md)).

Both sit behind one port, `ProcessedEventRepo.TryMarkProcessed(ctx, eventId,
at) (alreadyProcessed bool, err error)`.

Observable consequences, each covered by a unit test:

| Redelivered event | Effect |
|---|---|
| `StockReserved` | usable quantity is **not** double-decremented |
| `ReservationRevoked` | usable quantity is **not** double-incremented |
| `ShiftPlanCommitted` | the labour projection is **not** re-written |
| `TaskCompleted` | `RecordCompletion` is **not** called a second time |
| `OrderAllocated` / `OrderPartiallyAllocated` | `EnqueueWorkUnit` is **not** called a second time per line |
| `WorkDemandReleased` | `EnqueueWorkUnit` is **not** called a second time per demand |

The last one matters operationally: `WorkUnit.Complete` already rejects
double-completion with `ErrAlreadyCompleted`, so the aggregate would be safe
regardless. But without the `id` check, every redelivery would surface a
domain error from a perfectly normal Kafka behaviour, and an error that is
sometimes meaningless is an error nobody reads. Deduplicating first keeps
`ErrAlreadyCompleted` meaning what it says. Since
[ADR-0043](../adr/0043-taskcompleted-already-completed-skip.md), even the
distinct-event-id case — a second, different task completing an
already-completed unit — is a classified, INFO-logged, processed skip
(`TaskCompletedAlreadyCompleted`), so the inbound Kafka path never surfaces
`ErrAlreadyCompleted` at all; it remains reachable, as a `409`, only through
the REST complete endpoint.

## Configuration

| Env var | Default | Effect |
|---|---|---|
| `KAFKA_BROKERS` | **required** | Comma-separated brokers. The inbound consumer is always on. |
| `KAFKA_CONSUMER_GROUP` | **required** | Consumer group of the integration-event consumer (the chart renders `wes-work-planning`); set a unique value for any second process on the shared broker. |
| `EVENT_PUBLISHER` | `kafka` | Kept for the chart and infra; `kafka` is the only value (`log` is a boot error). |
| `PATH_CATALOGUE_SOURCE` | `file` | `kafka` replays `warehouse.process-path-management.events` into the catalogue; requires `KAFKA_BROKERS`. |
| `PRODUCT_CLASSIFICATION_MODE` / `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` | `kafka` / **required** | The `ProductClassified` consumer always runs under that group; `permissive`/`off` are boot errors. |
| `PACK_VIEW_CONSUMER_GROUP` | **required** | The pack-level consumer (`ProductPackLevelDeclared` / `Retired` / `Measured`) always runs under that group; it must differ from `PRODUCT_CLASSIFICATION_CONSUMER_GROUP`. |
| `REPLENISHMENT_MODE` / `REPLENISHMENT_CONSUMER_GROUP` | `kafka` / **required** | The replenishment consumer always runs under that group; `permissive`/`off` are boot errors. |
| `OUTBOX_RELAY_INTERVAL` | `1s` | Idle sleep of the outbox relay (always on). |

Every variable of every binary is on [Configuration](../operations/configuration.md).

## Synchronous and MCP edges

Kafka carries every business integration, but not every edge:

| Direction | Peer | Protocol | Contract | Failure behaviour |
|---|---|---|---|---|
| inbound | `warehouse-console` (this repo's `web/` remote, `planning_mfe`) | REST via Kong (`/api/wes-work-planning/*`) | `apis/openapi.yaml` | RFC 7807 problems ([Errors](../api/errors.md)) |
| inbound | `warehouse-ops-agent` | MCP (`WES_WORK_PLANNING_MCP_ENDPOINT`) and REST (`WES_WORK_PLANNING_REST_URL`, `WES_WORK_PLANNING_REPORTS_REST_URL`) in that repo's config | [MCP tools](../mcp/tools.md), `apis/openapi.yaml`, `/reports/throughput` | tool errors / problem responses; this service keeps no state about the caller |
| inbound | `e2e-tests` harness | REST and Kafka | same | must use its own `KAFKA_CONSUMER_GROUP` when it runs a local binary |

Absent edges, on purpose:

- **facility-layout → REST**: the commit-time travel-distance lookup was
  retired with the shift plan; `TRAVEL_DISTANCE_MODE` and
  `FACILITY_LAYOUT_BASE_URL` are gone
  ([ADR-0049](../adr/0049-charge-forecast-and-shift-plan-move-to-warehouse-planning.md)).
  This service makes no outbound synchronous call.
- **warehouse-planning**: it owns the charge forecast and the labour plan
  (`PUT /workload-forecasts/{site_id}/{path_id}`,
  `PUT /labour-plans/{site_id}/{shift_id}/{path_id}`); no message flows
  between us; our two old planning POSTs answered `410` naming those routes for
  one release and were removed in stage E (a POST answers `404`).
- **order-management → REST**: it no longer calls
  `POST /paths/{pathId}/work-units`; `OrderAllocated` choreography replaced it
  ([ADR-0031](../adr/0031-order-allocated-choreography.md)). There is no reply
  event.
- **inventory-storage → REST**: the synchronous classification lookup was
  retired; `PRODUCT_CLASSIFICATION_MODE=http` fails the boot
  ([ADR-0035](../adr/0035-product-classification-local-copy.md)).
- **workforce-management**: only its `ShiftPlanCommitted` is consumed, as a
  pure projection; this service never calls it
  ([ADR-0006](../adr/0006-labor-plan-view-not-shift-plan.md)).
- **Six of the eight published events** have no consumer today (only
  `WorkReleased` and `PathCapacityChanged` do, besides this service's own
  analytics projector).
- No REST or MCP surface requires authentication
  ([ADR-0016](../adr/0016-remove-rest-mcp-static-bearer-auth.md)).

## Failure behaviour per consumed edge

| Topic | On a non-CloudEvent | On a handler error | Redelivery |
|---|---|---|---|
| workforce, inventory, fulfillment, order-management, network-inventory-planning | straight to `<topic>.dlq`, committed | 3 attempts (100 ms → 2 s, jittered), then `<topic>.dlq` with `x-dlq-*` headers, committed | no-op via `processed_events` |
| `warehouse.product-master.events` | WARN, committed | retried until success; never skipped | no-op via `processed_events`; stale versions ignored |
| `warehouse.process-path-management.events` | WARN, skipped | ERROR, skipped | state rebuild, replays every boot |
| `warehouse.wes.analytics` (projector) | WARN, skipped | ERROR, skipped (already committed) | no-op via the analytics processed-event tables |

If a DLQ publish itself fails, the integration consumer stops (offset not
committed, nothing lost) until the pod restarts — see
[Troubleshooting](../operations/troubleshooting.md#kafka-consumption).

## Verifying it end to end

There is a build-tagged integration test (`//go:build integration`) that
publishes real `ShiftPlanCommitted`- and `StockReserved`-shaped messages and
asserts the read models update, plus one for the Kafka-backed process-path
catalogue. Both start their own Kafka broker with testcontainers, so they need
Docker but no environment variables; the default `go test ./...` never needs a
broker:

```sh
go test -tags=integration ./internal/adapters/inbound/kafka/... ./internal/adapters/outbound/kafkacatalog/...
```

For a manual smoke test, see [Running locally](../overview/running-locally.md#pointing-at-another-broker).

---
id: domain-events
title: Domain events
sidebar_label: Domain events
sidebar_position: 10
description: Every domain event this context publishes and every integration event it consumes, with full CloudEvents type, topic, partition key, payload, producer and consumers.
---

# Domain events

Eight past-tense domain events are declared in
`internal/domain/shared/events.go`. All implement one interface:

```go
type DomainEvent interface {
    EventName() string
    OccurredAt() time.Time
}
```

`OccurredAt` comes from the injected `Clock` port, never from `time.Now()`
inside the domain, so every event assertion in the test suite is exact.

## Published

All eight go to **`warehouse.work-planning.events`** (and a copy of each to
`warehouse.wes.analytics` for this service's own analytics projector) as
CloudEvents 1.0 structured-mode JSON. The Kafka **partition key** is the
CloudEvents `subject`: the **work unit id** for `workunit` events, the
**path id** for every other event
([ADR-0024](../adr/0024-kafka-hash-balancer-partition-affinity.md)).
`dataschema` is `urn:warehouse:wes-work-planning:events:<EventName>:v1`
(`:analytics:` on the analytics topic).

| Full CloudEvents type | Key / subject | `data` fields | Raised by | Known consumers |
|---|---|---|---|---|
| `com.warehouse.wes.work-planning.workunit.WorkUnitCreated` | work unit id | `path_id`, `work_unit_id`, optional `reference` and `line_no` ([ADR-0041](../adr/0041-work-unit-created-origin.md)) | `EnqueueWorkUnit` (REST, `ApplyOrderAllocated`, `ApplyWorkDemandReleased`) and `ApplySlotPlanApproved` | order-management's release-confirmation consumer, opt-in (`RELEASE_CONFIRMATION_MODE=kafka`, off by default); it matches `reference` and `line_no` |
| **`com.warehouse.wes.work-planning.workunit.WorkReleased`** | work unit id | `path_id`, `work_unit_id`, `cpt`, `ref`, optional `required_capabilities`, `fragile`, `gift_wrap`, `line_no` ([ADR-0036](../adr/0036-work-unit-line-no-on-work-released.md)), transfer fields ([ADR-0033](../adr/0033-transfer-work-demand-choreography.md)), `relocation` on RELOCATE units ([ADR-0040](../adr/0040-slot-plan-relocation-work.md)), `replenishment` on REPLENISH units ([ADR-0042](../adr/0042-pick-face-replenishment-work.md)) | `ReleaseNextWork` (REST or MCP) | **fulfillment-execution** — `internal/adapters/inbound/kafka/consumer.go` turns it into a `Task` |
| `com.warehouse.wes.work-planning.workunit.WorkUnitCompleted` | work unit id | `path_id`, `work_unit_id` | `RecordCompletion` (REST or `ApplyTaskCompleted`) | — |
| `com.warehouse.wes.work-planning.workpool.BacklogThresholdBreached` | path id | `path_id` | `SampleBacklog` when backlog depth exceeds the alarm threshold; the owner-side sampler on the rising edge ([ADR-0057](../adr/0057-owner-side-flow-sampler.md)) | exception-management |
| `com.warehouse.wes.work-planning.workpool.RateDeviationDetected` | path id | `path_id` | **nothing** — reserved for a future detection rule, not emitted (decided 2026-10-06: kept) | — |
| `com.warehouse.wes.work-planning.workpool.PathThrottled` | path id | `path_id` | `RebalanceDecision`, flow-fed pool over threshold; the owner-side sampler on the rising edge (ADR-0057) | — |
| `com.warehouse.wes.work-planning.workpool.LaborReassignmentFlagged` | path id | `path_id` | `RebalanceDecision`, release-fed pool at WIP limit with backlog; the owner-side sampler on the rising edge (ADR-0057) | — |
| **`com.warehouse.wes.work-planning.workpool.PathCapacityChanged`** | path id | `path_id`, `cutoff_at`, `remaining_units`, `known` | `SampleBacklog`, only when `cutoffAt` is supplied ([ADR-0018](../adr/0018-path-capacity-changed.md)) | **order-management** — `internal/adapters/outbound/kafkapathcapacity/consumer.go`; **network-fulfillment** — `internal/adapters/outbound/pathcapacitycache/consumer.go` |
| `com.warehouse.wes.work-planning.workpool.PathBacklogObserved` | `<site_id>/<path_id>` | `site_id`, `path_id`, `observed_at`, `version`, `window_seconds`, `completed_units`, `buckets` | `PublishPathBacklog`, only when `PATH_BACKLOG_INTERVAL` is set ([ADR-0060](../adr/0060-publish-path-backlog-by-cutoff.md)) | — |

`com.warehouse.wes.work-planning.charge.ChargeForecastReceived`,
`com.warehouse.wes.work-planning.plan.ShiftPlanCommitted` and
`com.warehouse.wes.work-planning.pathplan.PathPlanDriftDetected` are retired:
no longer published, still acknowledged by the analytics projector for the
topic's history
([ADR-0049](../adr/0049-charge-forecast-and-shift-plan-move-to-warehouse-planning.md)).
warehouse-planning publishes the labour plan and `LabourPlanDriftDetected` now.

Every event also reaches `cmd/wes-projector` via `warehouse.wes.analytics`
(consumer group `wes-analytics`); five of them move the
[release throughput report](../analytics/release-throughput-report.md).

Source of the table: `internal/domain/shared/events.go`,
`internal/adapters/outbound/kafka/publisher.go` (`eventTypeEntity`,
`subjectFor`, `dataFor`), `apis/asyncapi.yaml`, and `git grep` of each
sibling's `origin/develop`.

:::caution[Stated honestly]
`RateDeviationDetected` is declared in the domain, in `apis/asyncapi.yaml`
and in the analytics rollup, but no use case raises it — computing rate
deviation needs a time-windowed actual-rate projection that is not built.
**Decided 2026-10-06: kept reserved.** It is declared for a future detection
rule ([ADR-0020](../adr/0020-flowfed-path-observed-throughput-signal.md) defers
it), is not emitted today, and is not removed (removing a declared message would
be a contract removal).

Every event above is written to the transactional outbox and published to Kafka
by the always-on relay; `EVENT_PUBLISHER` accepts only `kafka`, there is no
log-only publisher ([ADR-0044](../adr/0044-postgres-and-kafka-are-the-only-runtime.md)).
:::

## Consumed

Consumer group `KAFKA_CONSUMER_GROUP` (mandatory; the chart renders `wes-work-planning`),
dispatching on the **full** `type`; unknown types are ignored; a non-CloudEvents
message goes straight to `<topic>.dlq`; a handler error is tried 3 times in
total (exponential backoff) and then dead-lettered. Each handler marks the CloudEvents `id` in
`processed_events` atomically with its effect
([ADR-0028](../adr/0028-processed-event-mark-atomic-with-handling.md)).

| Topic | Full CloudEvents type | Producer | Handled by |
|---|---|---|---|
| `warehouse.workforce.events` | `com.warehouse.wes.workforce-management.shiftplan.ShiftPlanCommitted` | workforce-management | `ObserveLaborPlan` → `LaborPlanObserved` (pure projection) |
| `warehouse.inventory.events` | `com.warehouse.wms.inventory-storage.reservation.StockReserved` | inventory-storage | `ObserveInventoryChange`, delta −quantity |
| `warehouse.inventory.events` | `com.warehouse.wms.inventory-storage.reservation.ReservationRevoked` | inventory-storage | `ObserveInventoryChange`, delta +quantity |
| `warehouse.fulfillment.events` | `com.warehouse.wes.fulfillment-execution.task.TaskCompleted` | fulfillment-execution | `ApplyTaskCompleted` → `RecordCompletion` |
| `warehouse.order-management.events` | `com.warehouse.wes.order-management.order.OrderAllocated` | order-management | `ApplyOrderAllocated` → `EnqueueWorkUnit` per line |
| `warehouse.order-management.events` | `com.warehouse.wes.order-management.order.OrderPartiallyAllocated` | order-management | same |
| `warehouse.slotting-optimization.events` | `com.warehouse.wms.slotting-optimization.slotplan.SlotPlanApproved` | slotting-optimization | `ApplySlotPlanApproved` → one RELOCATE unit per move, sequenced, superseding the site's older plan ([ADR-0040](../adr/0040-slot-plan-relocation-work.md)) |
| `warehouse.pick-face-replenishment.events` | `com.warehouse.wms.pick-face-replenishment.replenishment.ReplenishmentRequested` / `ReplenishmentCancelled` | pick-face-replenishment | `ApplyReplenishmentRequested` → ONE REPLENISH unit per request id; `ApplyReplenishmentCancelled` → cancels a still-Pending unit; only with `REPLENISHMENT_MODE=kafka` ([ADR-0042](../adr/0042-pick-face-replenishment-work.md)) |
| `warehouse.product-master.events` | `com.warehouse.wms.product-master.product.ProductClassified` | product-master | `ObserveProductClassification` → version-guarded upsert into `product_classification_copy` ([ADR-0035](../adr/0035-product-classification-local-copy.md)); own group `PRODUCT_CLASSIFICATION_CONSUMER_GROUP` |
| `warehouse.product-master.events` | `com.warehouse.wms.product-master.product.ProductPackLevelDeclared` | product-master | `ObservePackLevel` → version-guarded upsert into `product_pack_level_copy`, keyed by GTIN ([ADR-0045](../adr/0045-pack-aware-work-units.md)); own group `PACK_VIEW_CONSUMER_GROUP` |
| `warehouse.product-master.events` | `com.warehouse.wms.product-master.product.ProductPackLevelRetired` | product-master | `ObservePackLevel` → end-dates the level (`effective_to`); no-op for an unknown GTIN or an older `version` |
| `warehouse.product-master.events` | `com.warehouse.wms.product-master.product.ProductPackLevelMeasured` | product-master | `ObservePackLevel` → stores the measured dimensions; no-op for an unknown GTIN or an older `version` |
| `warehouse.process-path-management.events` | `com.warehouse.wes.process-path-management.processpath.ProcessPathCreated` / `ProcessPathUpdated` / `ProcessPathDeactivated` | process-path-management | `kafkacatalog.Consumer` (process-unique group, replays from earliest), only with `PATH_CATALOGUE_SOURCE=kafka` |

## Event flow through a shift

```mermaid
sequenceDiagram
    autonumber
    participant WM as workforce-management
    participant INV as inventory-storage
    participant OM as order-management
    participant WES as wes-work-planning
    participant FE as fulfillment-execution

    WM-->>WES: ShiftPlanCommitted from workforce
    Note over WES: projected to LaborPlanObserved
    INV-->>WES: StockReserved or ReservationRevoked
    Note over WES: projected to UsableInventoryObserved by SKU
    OM-->>WES: OrderAllocated
    WES->>WES: WorkUnitCreated per line
    Note over WES: POST /paths/pick-a/work-releases
    WES-->>FE: WorkReleased
    Note over FE: creates a Task
    FE-->>WES: TaskCompleted
    WES->>WES: WorkUnitCompleted
    Note over WES: GET /paths/pick-a/telemetry?cutoffAt=
    WES->>WES: BacklogThresholdBreached if over threshold, PathCapacityChanged
    Note over WES: POST /paths/pick-a/rebalance-decisions
    WES->>WES: PathThrottled or LaborReassignmentFlagged
```

Source: the use cases in `internal/application/usecases/`. Omits: MCP entry
points and analytics fan-out. The shift's forecast and labour plan are sent
to warehouse-planning, not here
([ADR-0049](../adr/0049-charge-forecast-and-shift-plan-move-to-warehouse-planning.md)).
Workforce's `ShiftPlanCommitted` is a **different event from a different
context** from the retired `plan.ShiftPlanCommitted` that shared its name
([ADR-0006](../adr/0006-labor-plan-view-not-shift-plan.md)).

## Why events carry so little

Most events carry only a `path_id`: a domain event is a *fact that something
happened*, and the smallest payload that identifies the subject keeps
consumers from treating the stream as data replication.

The exceptions are deliberate. `WorkReleased` is enriched **in the adapter**
with `cpt`, `ref`, `gift_wrap`, `line_no` and classification hints so fulfillment-execution
can build a `Task` without calling back. `PathCapacityChanged` is a
*report*, so it carries the figures it reports.

## Wire format

Envelope, headers and examples: [Events](../api/events.md) and
`.claude/rules/cloudevents-envelope.md`
([ADR-0027](../adr/0027-cloudevents-mandatory-event-envelope.md)).

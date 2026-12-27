---
paths:
  - "docs/docs/adr/**"
---

# ADR index (0001–0036)

Full records live in `docs/docs/adr/` (index: `docs/docs/adr/index.md`).
Read the relevant ADR before reversing a documented decision.

- 0001 hexagonal ports and adapters
- 0002 waveless continuous release
- 0003 flow balancing as a domain service
- 0004 Kafka integration events (envelope parts superseded by 0027)
- 0005 RFC 7807 problem details
- 0006 Labor Plan View vs. Workforce's own ShiftPlan model
- 0007 arch-go fitness tests
- 0008 MCP inbound adapter (auth section superseded by 0016)
- 0009 product classification propagation to `WorkReleased` (live HTTP lookup superseded by 0035)
- 0010 gift-wrap as a `WorkReleased` characteristic
- 0011 analytics data product
- 0012 process-path catalogue validation (amended by 0030)
- 0013 standard metrics convention
- 0014 transactional outbox
- 0015 REST identity / static bearer scopes (added auth; SUPERSEDED by 0016)
- 0016 removes REST/MCP static-bearer auth fleet-wide
- 0017 travel-distance lookup on `CommitShiftPlan` (SUPERSEDED by 0049: removed)
- 0018 `PathCapacityChanged` integration event (consumed by order-management and network-fulfillment)
- 0019 reconcile committed `PathPlan` against `LaborPlanObserved` (SUPERSEDED by 0049: the drift moved to warehouse-planning)
- 0020 FlowFed paths stay `Known=false`; observed-throughput signal proposed
- 0021 CloudEvents dual-mode migration (SUPERSEDED by 0027)
- 0022 Idempotency-Key middleware for `POST /paths/{pathId}/work-units`
- 0023 read-only retry, Kafka DLQ, graceful shutdown (circuit breaker removed by 0049: no client builds one)
- 0024 Kafka Hash balancer (partition affinity) on every outbound writer
- 0025 per-workload HPA and pgxpool tuning
- 0026 golang-migrate over a direct Postgres connection, not PgBouncer
- 0027 CloudEvents 1.0 is the mandatory envelope (supersedes 0021 and the envelope parts of 0004)
- 0028 processed-event mark commits atomically with the handling it guards
- 0029 optimistic concurrency for the `WorkPool` aggregate
- 0030 Kafka-sourced process-path catalogue (`PATH_CATALOGUE_SOURCE=kafka`) and boot-time dial retry (amends 0012)
- 0031 consume `OrderAllocated`/`OrderPartiallyAllocated` by choreography, fire-and-forget
- 0032 retention sweeper for `idempotency_keys` and published `outbox_events`
- 0033 consume network-inventory-planning's `WorkDemandReleased` into transfer-referenced work units (choreography; `WorkReleased` carries optional transfer context)
- 0034 `ConfigurePool` command (`PUT /paths/{pathId}/pool`): sets a pool's feed mode and WIP limit; lowering below current WIP never evicts, releases pause until WIP < limit
- 0035 product classification from a local Postgres copy of product-master's `ProductClassified` (`warehouse.product-master.events`, group `PRODUCT_CLASSIFICATION_CONSUMER_GROUP`); `PRODUCT_CLASSIFICATION_MODE=kafka` (default; `permissive`/`off`/`http` rejected at boot since 0044); supersedes 0009's live lookup
- 0036 `WorkUnit` stores the order `line_no` it already receives on `OrderAllocated`; `WorkReleased` v1 carries it as an optional `line_no` on the integration and analytics topics (per-line pick confirmation downstream)
- 0044 Postgres and Kafka are the only runtime: `cmd/wes`, `cmd/mcp`, `cmd/wes-projector` have no in-memory repos, log sink, direct publisher or optional relay/consumer; mandatory env vars and `permissive`/`off`/`log` are boot errors that name the variable; real `/readyz`; memory adapters are test doubles
- 0048 `WorkReleased` publishes top-level `site_id` for every work kind whose unit carries one (transfer ADR-0033, order work via OrderAllocated/OrderPartiallyAllocated's additive `site_id`, RELOCATE plan site, REPLENISH request site); pick plans gain `from_bin` from the local slot-plan forward-pick face (Phase 2: reserved-bin propagation); golden fixtures for RELOCATE/REPLENISH now carry `site_id`, site-less payloads unchanged
- 0049 charge forecast and shift plan move to warehouse-planning: both POSTs answered 410 for one release, then were removed at stage E (404; ADR 0050 decision 6 retires the `*-moved` problem types), `ChargeForecastReceived`/`ShiftPlanCommitted`/`PathPlanDriftDetected` retired, travel distance and drift reconciliation removed, tables kept (supersedes 0017 and 0019)
- 0053 `PICK_SOURCE_MODE` slotplan (default) / allocation: a single-allocation order line becomes an EACH pick plan from `OrderAllocated` `lines[].allocations` (`from_bin` = its bin); `WorkReleased.data.pick.container_id` optional; multi-tote lines unchanged + `pick_allocation_split_total` (migration 0019)
- 0061 consume `ReplenishmentPriorityRaised`: a still-Pending REPLENISH unit becomes URGENT, CPT = min(current, event time + urgent horizon)
- 0060 `PathBacklogObserved`: versioned backlog snapshot per (site, path) by CPT cutoff; `PATH_BACKLOG_INTERVAL` default 0 (off) (migration 0021)
- 0062 consume `PickShortReported`: the released pick unit named by `work_unit_id`, else of `order_ref`/`line_no`, ends `Shorted`, WIP slot freed, no `WorkUnitCompleted` (migration 0022)
- 0063 count work: `COUNT_MODE=kafka` (default off) plans `count-<task_id>` on `COUNT` from inventory-storage `CountTaskRaised`; `CountTaskCompleted` withdraws a Pending one (migration 0023)

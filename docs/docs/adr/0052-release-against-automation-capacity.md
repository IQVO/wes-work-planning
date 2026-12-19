---
id: 0052-release-against-automation-capacity
slug: /adr/0052-release-against-automation-capacity
title: "0052. Release refuses a pool bound to a saturated or unavailable automation subsystem (opt-in, default off)"
sidebar_label: "52. Release against automation capacity"
sidebar_position: 52
description: "ADR 0052: wes-work-planning consumes material-flow-control's SubsystemCapacityChanged into a last-write-wins read model and, when AUTOMATION_CAPACITY_MODE=enforce, ReleaseNextWork refuses a pool whose bound subsystem is UNAVAILABLE (or saturated past AUTOMATION_OPEN_WORK_FACTOR) with 409 automation-capacity-held. Modes off (default), observe, enforce; the binding is a pool setting."
---

# 0052. Release refuses a pool bound to a saturated or unavailable automation subsystem

Date: 2026-12-04

## Status

Accepted (2026-12-04; its three PRs have merged). Amends [ADR 0050](./0050-every-problem-type-has-a-replay-class.md)
(two new problem types) and relies on [ADR 0028](./0028-processed-event-mark-atomic-with-handling.md)-style
processed-event claims. Part of wave W0.4 of the network-and-WCS campaign. Implemented on `develop` (status updated 2026-12-18 from Proposed; see commit 262abb9).

## Context

Goods-to-person work is fed by an automation subsystem (an AS/RS, an AMR fleet, a
station) that material-flow-control (MFC) measures. MFC publishes
`SubsystemCapacityChanged{subsystem_kind AMR_FLEET|ASRS|STATION, subsystem_id, status,
units_total, units_available, open_work, capacity_per_hour, buffer_limit, occupied,
queue_depth, measured_at}` on `warehouse.material-flow-control.events`, on change only,
never periodically. Nothing in this context reads it: the pool releases goods-to-person
work into an AS/RS that is held.

Release here is pull-based per path pool (`ReleaseNextWork`, ADR 0002), not a scheduler,
and the WIP limit is already a refusal (`ErrWIPLimitReached`). Nothing on a work unit or
a pool names a subsystem (a unit carries `site_id` and a `from_bin`; the container id is
W0.3 and is not needed here).

## Decision

1. **A new opt-in consumer and read model.** One consumer group
   (`AUTOMATION_CAPACITY_CONSUMER_GROUP`, stable) reads
   `warehouse.material-flow-control.events` and dispatches on the full type
   `com.warehouse.wes.material-flow-control.subsystemcapacity.SubsystemCapacityChanged`.
   The other six MFC types (and any later type) are committed past, never dead-lettered.
   Table `automation_capacity(subsystem_kind, subsystem_id) PK` holds the last snapshot,
   **last write wins by `measured_at`**: an older `measured_at` than stored is dropped. The
   CloudEvents id is claimed in the same unit of work (ADR 0028). This is the first
   consumer of this repo with an `off` mode; ADR 0044's "permissive and off are boot errors"
   applies to the always-on consumers and is untouched, because the variable is its own.
2. **The binding is a pool setting.** `WorkPool` carries `automationBindings
   [{kind, id}]`, set by `ConfigurePool` (`PUT /paths/{pathId}/pool`, optional member;
   absent leaves it unchanged, `[]` clears it). It is not derived per work unit: a
   goods-to-person path is its own pool. A pool with no bindings is never held, whatever
   the mode.
3. **The rule is per kind and pure** (`internal/domain/automation`). A binding with no
   stored row is unknown and releases (fail open, ADR 0013). Otherwise:
   - `UNAVAILABLE` holds (reason `UNAVAILABLE`);
   - `AMR_FLEET` / `ASRS`: with `AUTOMATION_OPEN_WORK_FACTOR` > 0, `open_work >
     factor * units_available` holds (`SATURATED`);
   - `STATION`: with the factor > 0, `queue_depth > factor * max(buffer_limit, 1)` holds
     (`SATURATED`);
   - `DEGRADED` does not hold by itself. The multiple is applied per kind and never across
     kinds, because the units mean different things per kind.
   The factor defaults to `0`: no measured saturation multiple exists yet, so only
   `UNAVAILABLE` holds until the W0.7 reports give one.
4. **The refusal lives in `ReleaseNextWork`.** After the pool is loaded: an empty pool
   still answers `ErrEmptyPool` first; then the automation check; then the WIP limit.
   A held pool releases nothing and units are **not skipped**: the head unit keeps its
   earliest-CPT order (a mixed pool is a configuration smell). The refusal is
   `release.ErrAutomationHeld` (carries kind, id, reason), answered `409
   automation-capacity-held`, replay class RETRYABLE (same class as `wip-limit-reached`:
   raised before any write; the state changes by an MFC event). A2A and MCP map it the
   same way and all three binaries wire the same use case.
5. **Opt-in modes**, `AUTOMATION_CAPACITY_MODE`:
   - `off` (default): no consumer starts, no table is read, release is byte-identical;
   - `observe`: the consumer runs and the table fills; a refusal that `enforce` would have
     answered increments `release_automation_would_hold_total{kind,id,reason}` and the
     release proceeds;
   - `enforce`: refuses with `automation-capacity-held`.
   An unknown mode, a negative or non-numeric factor, or a missing group in a non-off mode
   is a boot error naming the variable.
6. **Staleness.** MFC publishes on change only, so a stale `UNAVAILABLE` persists if MFC
   dies. v1 has no expiry: failing closed on the last known state is the safe side for
   equipment. The read model keeps `measured_at` and `received_at` so an alert on `now -
   measured_at` of a bound subsystem (15 minutes recommended) can be built without a
   schema change.
7. **Contract.** MFC's `apis/asyncapi.yaml` is pinned (`contracts/pinned.json`). The
   consumer-contract test is scoped to the one declared type: it asserts the pinned
   schema's `required` list holds every field the decoder reads (derived from the decoder's
   json tags), their types, the `subsystem_kind` and `status` enums, the type string and
   the `dataschema`, and never the producer's catalogue size.

## Consequences

- Default behaviour is unchanged; with `off` nothing starts, and `enforce` with no
  bindings is also unchanged (legacy-unchanged tests for both).
- Counters `automation_capacity_observed_total{kind,id}`,
  `release_automation_held_total{kind,id,reason}` and
  `release_automation_would_hold_total{kind,id,reason}`; the table is the evidence for
  hold-time reports.
- Two migrations: `0017_automation_capacity` (the read model table) and `0018_work_pool_automation_bindings` (`work_pools.automation_bindings JSONB NULL`); both additive, neither touches an existing row.
- Follow-ups outside this repo: remove `x-no-consumer-reason` on
  `SubsystemCapacityChanged` in material-flow-control (and refresh this repo's pin), the
  `AUTOMATION_*` values and chart env in warehouse-infra (left `off`), the ecosystem
  consumer entry.
- Open: a per-unit link (from `from_bin` or the container id, W0.3) can replace the pool
  binding later; a time-based expiry of a silent MFC.

---
id: 0060-publish-path-backlog-by-cutoff
title: "ADR-0060: Publish the path backlog by cutoff"
---

# ADR-0060: Publish the path backlog by cutoff

## Status

Accepted

## Context

An in-shift projection (will this process path finish before its CPT cutoff?)
needs the open work of each path by cutoff. No published event carries it:
`WorkUnitCreated` has no cutoff and no site, `WorkUnitCompleted` has neither,
`WorkReleased` covers released units only, and `BacklogThresholdBreached`
carries only the path. The data is in `work_units` (`site_id`, `path_id`,
`cpt`, `state`, `completed_at`).

## Decision

This service publishes `PathBacklogObserved`
(`com.warehouse.wes.work-planning.workpool.PathBacklogObserved`) on
`warehouse.work-planning.events`, key and `subject` `<site_id>/<path_id>`,
through the transactional outbox (ADR-0014).

- **Full state, not deltas.** `data` is `site_id, path_id, observed_at,
  version, window_seconds, completed_units, buckets[{cutoff_at, pending_units,
  released_units}]`. A consumer keeps only the greatest `version` per
  (site, path); a lost or repeated message heals at the next pass.
- **What counts.** One unit is one work unit. `pending_units` are Pending
  units, blocked ones included; `released_units` are Released, not yet
  completed; Cancelled and Completed units are in no bucket. Buckets are the
  distinct cutoffs, ascending, overdue ones included. `completed_units` counts
  the units completed in the window before `observed_at`.
- **When.** A scheduled pass publishes every (site, path) with open work, and
  once more, with `buckets: []`, when such a path drains.
- **Versions** live in `path_backlog_publications` (migration 0021), one row
  per (site, path), never deleted. The claim (`FOR UPDATE SKIP LOCKED`), the
  read, the outbox insert and the version save share one transaction, and a
  key published less than 0.9 of an interval ago is skipped, so replicas do
  not multiply the messages.
- **Off by default.** `PATH_BACKLOG_INTERVAL` (default `0`) turns it on;
  `PATH_BACKLOG_WINDOW` (default `30m`) sets the window.
- **Its own driver.** It is started beside the flow sampler (ADR-0057) with
  the same loop, not inside it: the two have different cadences and keys, and
  one can be on while the other is off.
- **Site-less units** cannot be keyed and are not published. They are counted
  in `wes.path_backlog.siteless_units`.
- The analytics stream (`warehouse.wes.analytics`) does not carry this event:
  it is a snapshot of state the lifecycle events already record there.

## Consumers of the topic

Checked on each repository's `origin/develop` on 2026-12-26; all ignore a type
they do not handle: fulfillment-execution (`decodeWorkReleased`),
order-management (`releaseConfirmationRequestFrom` and
`kafkapathcapacity`), network-fulfillment (`pathcapacitycache`),
exception-management (handler map lookup). No consumer of the new type exists
yet.

## Consequences

- Coverage is partial: only work this service plans. Pack, SLAM and rebin
  tasks created inside fulfillment-execution are not in it, and neither are
  orders not yet enqueued.
- Up to one message per active (site, path) per interval, which every consumer
  of the topic reads and drops, and which the replay-from-earliest caches
  replay. Choose the interval with that in mind.
- A pass reads the open units of every key; migration 0021 adds two partial
  indexes on `work_units`. They are built inside the migration transaction,
  which blocks writes to `work_units` while they build.
- A key that drains while the publisher is off is told the next time it runs.
- `apis/asyncapi.yaml` changes, so the pinned copies of it (this repository's
  own consumer test data and the four consumers above) go stale when this
  merges, and are refreshed in the same merge window by copying the file.
- No route, no existing payload and no existing behaviour changes.
- Rejected: adding `cpt` and `site_id` to the lifecycle events and rebuilding
  the backlog in the consumer (the copy drifts and never heals).

Feature: Publishing the backlog per process path and cutoff
  As the planner of the shift
  I want the open work of every process path by CPT cutoff
  So that a cutoff at risk can be seen before it is missed (ADR-0060)

  Background:
    Given the WES Work Planning service is running

  @bdd
  Scenario: Two cutoffs give two buckets
    Given work unit "wu-1" of site "site-1" on path "pick-a" with cutoff "2026-08-21T10:00:00Z"
    And work unit "wu-2" of site "site-1" on path "pick-a" with cutoff "2026-08-21T16:00:00Z"
    When the backlog is published
    Then 1 backlog snapshot is published in the last pass
    And the snapshot of site "site-1" path "pick-a" has version 1 and these buckets:
      | cutoff               | pending | released |
      | 2026-08-21T10:00:00Z | 1       | 0        |
      | 2026-08-21T16:00:00Z | 1       | 0        |

  @bdd
  Scenario: A drained path is published empty once
    Given work unit "wu-1" of site "site-1" on path "pick-a" with cutoff "2026-08-21T10:00:00Z"
    And the backlog is published
    And work is released from process path "pick-a"
    And the WorkUnit "wu-1" is recorded as completed
    When the backlog is published
    Then the snapshot of site "site-1" path "pick-a" has version 2 and no buckets
    And the snapshot of site "site-1" path "pick-a" counts 1 completed unit
    When the backlog is published
    Then 0 backlog snapshots are published in the last pass

  @bdd
  Scenario: A work unit with no site is left out
    Given work unit "wu-1" of no site on path "pick-a" with cutoff "2026-08-21T10:00:00Z"
    When the backlog is published
    Then 0 backlog snapshots are published in the last pass

  @bdd
  Scenario: Without a publishing pass no snapshot is raised
    Given work unit "wu-1" of site "site-1" on path "pick-a" with cutoff "2026-08-21T10:00:00Z"
    And work is released from process path "pick-a"
    And the WorkUnit "wu-1" is recorded as completed
    Then 0 backlog snapshots are published in the last pass

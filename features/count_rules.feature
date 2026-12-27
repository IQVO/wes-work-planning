# ADR-0063: count work planned from inventory-storage's count tasks.
Feature: Count work
  As the WES planner
  I want every count task released as work on the COUNT path
  So that a bin that needs counting is counted

  Background:
    Given the WES Work Planning service is running

  @bdd
  Scenario: A count task becomes one COUNT unit and is released
    When inventory-storage publishes CountTaskRaised event "evt-c1" for task "ct-1" of bin "BIN-1" due "2026-08-22T00:00:00Z"
    And inventory-storage publishes CountTaskRaised event "evt-c2" for task "ct-1" of bin "BIN-1" due "2026-08-22T00:00:00Z"
    Then the Work Pool telemetry for process path "COUNT" reports backlog depth 1 and WIP 0
    When work is released from process path "COUNT"
    Then the released WorkUnit is "count-ct-1"

  @bdd
  Scenario: A task settled before release is withdrawn
    When inventory-storage publishes CountTaskRaised event "evt-c1" for task "ct-1" of bin "BIN-1" due "2026-08-22T00:00:00Z"
    And inventory-storage publishes CountTaskCompleted event "evt-c2" for task "ct-1"
    And the WorkUnit "count-ct-1" is requested by its id
    Then the WorkUnit in the response is in state "Cancelled"
    And the Work Pool telemetry for process path "COUNT" reports backlog depth 0 and WIP 0

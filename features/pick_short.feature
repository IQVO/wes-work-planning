# ADR-0062: a reported short pick ends the released work unit and frees its WIP slot.
Feature: A short pick frees the WIP slot
  As the WES planner
  I want a short pick to stop holding its WIP slot
  So that the path keeps releasing work

  Background:
    Given the WES Work Planning service is running

  @bdd
  Scenario: A short pick frees the slot without counting as completed work
    Given order-management publishes OrderAllocated event "evt-o1" for order "order-900" promised for "2026-08-22T00:00:00Z" with lines:
      | line_no | sku   | path_id     | gift_wrap |
      | 1       | SKU-1 | pick-zone-a | false     |
    And work is released from process path "pick-zone-a"
    When fulfillment-execution publishes PickShortReported event "evt-s1" for order "order-900" line 1
    And the WorkUnit "order-900-line-1" is requested by its id
    Then the WorkUnit in the response is in state "Shorted"
    And the Work Pool telemetry for process path "pick-zone-a" reports backlog depth 0 and WIP 0
    And 0 "WorkUnitCompleted" events were published

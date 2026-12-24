package kafka

import (
	"testing"

	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

// ADR-0053: WorkReleased.data.pick.container_id is additive and OPTIONAL:
// present only when the plan names a container, absent otherwise, so every
// payload of a plan without one stays byte-identical.
func TestPickData_CarriesContainerIDWhenPlanned(t *testing.T) {
	plan, err := pickPlanWithBin(t, "AS-BIN-1").WithContainerID("TOTE-0001")
	if err != nil {
		t.Fatal(err)
	}
	got := pickData(pickUnitFixture(t, workunit.WithPick(plan)))
	if got["container_id"] != "TOTE-0001" {
		t.Fatalf("container_id = %v, want TOTE-0001", got["container_id"])
	}
	if got["from_bin"] != "AS-BIN-1" {
		t.Fatalf("from_bin = %v", got["from_bin"])
	}
}

func TestPickData_OmitsContainerIDWhenUnplanned(t *testing.T) {
	if _, present := pickData(pickUnitFixture(t))["container_id"]; present {
		t.Fatal("container_id must be omitted when the plan names no container")
	}
}

package main

import (
	"testing"

	"github.com/claudioed/wes-work-planning/internal/automationenv"
)

// ADR-0052 legacy-unchanged: with the default off nothing starts and nothing
// is left to stop.
func TestStartAutomationCapacityConsumer_OffStartsNothing(t *testing.T) {
	s := &serving{}
	s.startAutomationCapacityConsumer()
	if s.stopAutomation != nil {
		t.Fatal("AUTOMATION_CAPACITY_MODE=off must not start the consumer")
	}
	s.stopAutomationCapacityConsumerBounded() // safe when never started
}

func TestAutomationSettings_DefaultIsOff(t *testing.T) {
	got, err := automationenv.Load(func(string) string { return "" }, "")
	if err != nil || got.Enabled() {
		t.Fatalf("default settings = %+v, %v; want disabled", got, err)
	}
}

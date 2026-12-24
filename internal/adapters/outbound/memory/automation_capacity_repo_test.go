package memory_test

import (
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/testing/automationrepotest"
)

func TestAutomationCapacityRepo_Contract(t *testing.T) {
	automationrepotest.Run(t, func(*testing.T) ports.AutomationCapacityRepo { return memory.NewAutomationCapacityRepo() })
}

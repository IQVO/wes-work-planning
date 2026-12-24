//go:build integration

package postgres_test

import (
	"testing"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/testing/automationrepotest"
)

// The Postgres adapter passes the SAME contract suite as the in-memory twin.
func TestAutomationCapacityRepo_Postgres_Contract(t *testing.T) {
	automationrepotest.Run(t, func(t *testing.T) ports.AutomationCapacityRepo {
		db := outboxDB(t) // migrated, truncated shared database
		return postgres.NewAutomationCapacityRepo(db)
	})
}

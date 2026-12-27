package main_test

// Steps of features/count_rules.feature (ADR-0063): they drive the same use
// cases the count consumer calls.

import (
	"context"
	"time"

	"github.com/cucumber/godog"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
)

func registerCountSteps(sc *godog.ScenarioContext, w *world) {
	sc.Step(`^inventory-storage publishes CountTaskRaised event "([^"]*)" for task "([^"]*)" of bin "([^"]*)" due "([^"]*)"$`,
		func(eventId, taskId, bin, due string) error {
			dueAt, err := time.Parse(time.RFC3339, due)
			if err != nil {
				return err
			}
			catalogue := pathcatalog.New([]pathcatalog.PathDefinition{{Id: "COUNT", MatchPrefix: "count"}})
			uc := usecases.NewApplyCountTaskRaised(w.h.inbound.workUnits, w.h.pools, memory.NewProcessedEventRepo(), catalogue,
				w.h.published, memory.FixedClock{At: fixedNow})
			_, err = uc.Execute(context.Background(), usecases.ApplyCountTaskRaisedRequest{
				EventId: eventId, OccurredAt: fixedNow, TaskId: taskId, SiteCode: "SITE-1", Bin: bin, Reason: "MANUAL", DueAt: dueAt,
			})
			return err
		})
	sc.Step(`^inventory-storage publishes CountTaskCompleted event "([^"]*)" for task "([^"]*)"$`,
		func(eventId, taskId string) error {
			uc := usecases.NewApplyCountTaskCompleted(w.h.inbound.workUnits, w.h.pools, memory.NewProcessedEventRepo(), memory.FixedClock{At: fixedNow})
			_, err := uc.Execute(context.Background(), usecases.ApplyCountTaskCompletedRequest{EventId: eventId, OccurredAt: fixedNow, TaskId: taskId})
			return err
		})
}

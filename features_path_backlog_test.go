package main_test

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/cucumber/godog"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// pathBacklogSteps drives PublishPathBacklog over the scenario's in-memory
// adapters (features/path_backlog.feature, ADR-0060).
type pathBacklogSteps struct {
	w *world
	// lastPass holds the snapshots the latest publishing pass raised.
	lastPass []shared.PathBacklogObserved
}

func registerPathBacklogSteps(sc *godog.ScenarioContext, w *world) {
	s := &pathBacklogSteps{w: w}
	sc.Before(func(ctx context.Context, _ *godog.Scenario) (context.Context, error) {
		s.lastPass = nil
		return ctx, nil
	})
	sc.Step(`^work unit "([^"]*)" of site "([^"]*)" on path "([^"]*)" with cutoff "([^"]*)"$`, s.enqueueAtSite)
	sc.Step(`^work unit "([^"]*)" of no site on path "([^"]*)" with cutoff "([^"]*)"$`, s.enqueueSiteless)
	sc.Step(`^the backlog is published$`, s.publish)
	sc.Step(`^(\d+) backlog snapshots? (?:is|are) published in the last pass$`, s.passCount)
	sc.Step(`^the snapshot of site "([^"]*)" path "([^"]*)" has version (\d+) and these buckets:$`, s.buckets)
	sc.Step(`^the snapshot of site "([^"]*)" path "([^"]*)" has version (\d+) and no buckets$`, s.noBuckets)
	sc.Step(`^the snapshot of site "([^"]*)" path "([^"]*)" counts (\d+) completed units?$`, s.completed)
}

func (s *pathBacklogSteps) enqueueSiteless(id, path, cutoff string) error {
	return s.enqueueAtSite(id, "", path, cutoff)
}

func (s *pathBacklogSteps) enqueueAtSite(id, site, path, cutoff string) error {
	at, err := time.Parse(time.RFC3339, cutoff)
	if err != nil {
		return err
	}
	return s.w.h.enqueueAtSite(id, site, path, at)
}

func (s *pathBacklogSteps) publish() error {
	before := len(s.w.h.published.events)
	if _, err := s.w.h.publishBacklog.Execute(context.Background()); err != nil {
		return err
	}
	s.lastPass = nil
	for _, e := range s.w.h.published.events[before:] {
		if snapshot, ok := e.(shared.PathBacklogObserved); ok {
			s.lastPass = append(s.lastPass, snapshot)
		}
	}
	return nil
}

func (s *pathBacklogSteps) passCount(want int) error {
	if len(s.lastPass) != want {
		return fmt.Errorf("got %d snapshots, want %d", len(s.lastPass), want)
	}
	return nil
}

func (s *pathBacklogSteps) snapshot(site, path string) (shared.PathBacklogObserved, error) {
	for _, e := range s.lastPass {
		if e.SiteId == site && e.PathId.String() == path {
			return e, nil
		}
	}
	return shared.PathBacklogObserved{}, fmt.Errorf("no snapshot of %s/%s in the last pass", site, path)
}

func (s *pathBacklogSteps) buckets(site, path string, version int, table *godog.Table) error {
	e, err := s.snapshot(site, path)
	if err != nil {
		return err
	}
	if e.Version != int64(version) || len(e.Buckets) != len(table.Rows)-1 {
		return fmt.Errorf("version %d with %d buckets: %+v", e.Version, len(e.Buckets), e.Buckets)
	}
	for i, row := range table.Rows[1:] {
		b := e.Buckets[i]
		got := []string{b.CutoffAt.Format(time.RFC3339), strconv.Itoa(b.PendingUnits), strconv.Itoa(b.ReleasedUnits)}
		for j, cell := range row.Cells {
			if got[j] != cell.Value {
				return fmt.Errorf("bucket %d: got %v", i, got)
			}
		}
	}
	return nil
}

func (s *pathBacklogSteps) noBuckets(site, path string, version int) error {
	e, err := s.snapshot(site, path)
	if err != nil {
		return err
	}
	if e.Version != int64(version) || len(e.Buckets) != 0 {
		return fmt.Errorf("version %d buckets %+v", e.Version, e.Buckets)
	}
	return nil
}

func (s *pathBacklogSteps) completed(site, path string, want int) error {
	e, err := s.snapshot(site, path)
	if err != nil {
		return err
	}
	if e.CompletedUnits != want {
		return fmt.Errorf("completed_units = %d, want %d", e.CompletedUnits, want)
	}
	return nil
}

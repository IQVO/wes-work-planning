package usecases_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

type recordingMetrics struct {
	mu       sync.Mutex
	observed []automation.Binding
}

func (m *recordingMetrics) CapacityObserved(_ context.Context, b automation.Binding) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.observed = append(m.observed, b)
}
func (*recordingMetrics) ReleaseHeld(context.Context, automation.Binding, automation.Reason)      {}
func (*recordingMetrics) ReleaseWouldHold(context.Context, automation.Binding, automation.Reason) {}

func observeFixture() (*usecases.ObserveAutomationCapacity, *memory.AutomationCapacityRepo, *recordingMetrics) {
	repo := memory.NewAutomationCapacityRepo()
	m := &recordingMetrics{}
	uc := usecases.NewObserveAutomationCapacity(repo, memory.NewProcessedEventRepo()).WithMetrics(m)
	return uc, repo, m
}

func asrsCap(status automation.Status, at time.Time) automation.Capacity {
	return automation.Capacity{Kind: automation.KindASRS, ID: "A1", Status: status, UnitsTotal: 2, MeasuredAt: at}
}

func TestObserveAutomationCapacity_StoresAndCounts(t *testing.T) {
	uc, repo, m := observeFixture()
	at := time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)
	out, err := uc.Execute(context.Background(), usecases.ObserveAutomationCapacityRequest{EventId: "e1", Capacity: asrsCap(automation.StatusUnavailable, at), ReceivedAt: at})
	if err != nil || out != usecases.AutomationCapacityApplied {
		t.Fatalf("Execute = %v, %v; want Applied", out, err)
	}
	got, _ := repo.Snapshot(context.Background(), []automation.Binding{{Kind: automation.KindASRS, ID: "A1"}})
	if len(got) != 1 || got[0].Status != automation.StatusUnavailable {
		t.Fatalf("snapshot = %+v", got)
	}
	if len(m.observed) != 1 {
		t.Fatalf("observed counter = %d, want 1", len(m.observed))
	}
}

func TestObserveAutomationCapacity_RedeliveryIsDuplicate(t *testing.T) {
	uc, _, m := observeFixture()
	at := time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)
	req := usecases.ObserveAutomationCapacityRequest{EventId: "e1", Capacity: asrsCap(automation.StatusAvailable, at), ReceivedAt: at}
	if _, err := uc.Execute(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	out, err := uc.Execute(context.Background(), req)
	if err != nil || out != usecases.AutomationCapacityDuplicate {
		t.Fatalf("redelivery = %v, %v; want Duplicate", out, err)
	}
	if len(m.observed) != 1 {
		t.Fatalf("observed counter = %d after a redelivery, want 1", len(m.observed))
	}
}

func TestObserveAutomationCapacity_OlderMeasurementIsStaleAndNotCounted(t *testing.T) {
	uc, repo, m := observeFixture()
	at := time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC)
	ctx := context.Background()
	if _, err := uc.Execute(ctx, usecases.ObserveAutomationCapacityRequest{EventId: "e2", Capacity: asrsCap(automation.StatusUnavailable, at.Add(time.Minute)), ReceivedAt: at}); err != nil {
		t.Fatal(err)
	}
	out, err := uc.Execute(ctx, usecases.ObserveAutomationCapacityRequest{EventId: "e1", Capacity: asrsCap(automation.StatusAvailable, at), ReceivedAt: at})
	if err != nil || out != usecases.AutomationCapacityStale {
		t.Fatalf("older = %v, %v; want Stale", out, err)
	}
	got, _ := repo.Snapshot(ctx, []automation.Binding{{Kind: automation.KindASRS, ID: "A1"}})
	if got[0].Status != automation.StatusUnavailable {
		t.Fatalf("an older snapshot overwrote the newer one: %+v", got)
	}
	if len(m.observed) != 1 {
		t.Fatalf("observed counter = %d, want 1 (the stale one is not counted)", len(m.observed))
	}
}

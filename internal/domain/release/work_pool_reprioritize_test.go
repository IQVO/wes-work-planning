package release

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

func TestWorkPool_Reprioritize(t *testing.T) {
	at := time.Date(2026, 10, 17, 9, 0, 0, 0, time.UTC)
	pool := NewWorkPool(shared.PathId{}, ReleaseFed, 10, 0)
	for _, e := range []struct {
		id string
		in time.Duration
	}{{"a", time.Hour}, {"b", 2 * time.Hour}} {
		if err := pool.Enqueue(e.id, shared.NewCPT(at.Add(e.in))); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}
	// A later CPT never pushes an entry back.
	if err := pool.Reprioritize("a", shared.NewCPT(at.Add(5*time.Hour))); err != nil {
		t.Fatalf("later: %v", err)
	}
	if got := pool.Entries()[0].CPT.Time(); !got.Equal(at.Add(time.Hour)) {
		t.Fatalf("a cpt = %s", got)
	}
	if err := pool.Reprioritize("b", shared.NewCPT(at)); err != nil {
		t.Fatalf("earlier: %v", err)
	}
	if got, err := pool.ReleaseNext(); err != nil || got != "b" {
		t.Fatalf("released %q, %v; want b", got, err)
	}
	if err := pool.Reprioritize("b", shared.NewCPT(at)); !errors.Is(err, ErrAlreadyReleased) {
		t.Errorf("released entry: %v", err)
	}
	if err := pool.Reprioritize("ghost", shared.NewCPT(at)); !errors.Is(err, ErrUnknownEntry) {
		t.Errorf("unknown entry: %v", err)
	}
}

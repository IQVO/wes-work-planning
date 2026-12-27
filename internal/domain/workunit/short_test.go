package workunit_test

import (
	"errors"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
	"github.com/claudioed/wes-work-planning/internal/domain/workunit"
)

func TestWorkUnit_Short(t *testing.T) {
	at := time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		state workunit.State
		want  error
	}{
		{workunit.Released, nil},
		{workunit.Pending, workunit.ErrNotReleased},
		{workunit.Completed, workunit.ErrAlreadyCompleted},
		{workunit.Cancelled, workunit.ErrCancelled},
		{workunit.Shorted, workunit.ErrShorted},
	} {
		t.Run(tc.state.String(), func(t *testing.T) {
			u := workunit.Rehydrate(workunit.Snapshot{ID: "u", State: tc.state})
			if err := u.Short(at); !errors.Is(err, tc.want) {
				t.Fatalf("Short() = %v, want %v", err, tc.want)
			}
			if tc.want != nil {
				if u.State() != tc.state || u.ShortedAt() != nil {
					t.Fatalf("refused Short changed the unit: %v %v", u.State(), u.ShortedAt())
				}
				return
			}
			if u.State() != workunit.Shorted || u.ShortedAt() == nil || !u.ShortedAt().Equal(at) || u.CompletedAt() != nil {
				t.Fatalf("unit = %v shortedAt %v completedAt %v", u.State(), u.ShortedAt(), u.CompletedAt())
			}
		})
	}
}

// A Shorted unit is finished: every later transition is refused.
func TestWorkUnit_ShortedIsTerminal(t *testing.T) {
	now := time.Now()
	u := workunit.Rehydrate(workunit.Snapshot{ID: "u", State: workunit.Shorted, CPT: shared.NewCPT(now)})
	if err := u.Complete(now); !errors.Is(err, workunit.ErrAlreadyCompleted) {
		t.Errorf("Complete() = %v", err)
	}
	if err := u.Release(now); !errors.Is(err, workunit.ErrAlreadyReleased) {
		t.Errorf("Release() = %v", err)
	}
	if err := u.Cancel(now); !errors.Is(err, workunit.ErrAlreadyReleased) {
		t.Errorf("Cancel() = %v", err)
	}
	if st, err := workunit.ParseState("Shorted"); err != nil || st != workunit.Shorted {
		t.Errorf("ParseState = %v, %v", st, err)
	}
}

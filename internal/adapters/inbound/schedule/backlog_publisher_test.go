package schedule_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/inbound/schedule"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

type snapshotterFake struct {
	calls  int
	cancel context.CancelFunc
}

// Execute fails once, succeeds once, then stops the driver.
func (f *snapshotterFake) Execute(context.Context) (usecases.PathBacklogPass, error) {
	f.calls++
	switch f.calls {
	case 1:
		return usecases.PathBacklogPass{Failed: 1}, errors.New("boom")
	case 2:
		return usecases.PathBacklogPass{Published: 1}, nil
	}
	f.cancel()
	return usecases.PathBacklogPass{}, nil
}

func TestBacklogPublisher_RunKeepsGoingAfterAFailedPass(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &snapshotterFake{cancel: cancel}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	if err := schedule.NewBacklogPublisher(f, time.Millisecond, logger).Run(ctx); err != nil {
		t.Fatal(err)
	}
	if f.calls < 3 {
		t.Fatalf("calls = %d, want at least 3", f.calls)
	}
}

func TestNewBacklogPublisher_RejectsANonPositiveInterval(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected a panic")
		}
	}()
	schedule.NewBacklogPublisher(&snapshotterFake{}, 0, nil)
}

package schedule_test

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/inbound/schedule"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

type fakeSampler struct {
	passes atomic.Int32
	err    error
	// block, when set, holds every pass until it is closed.
	block chan struct{}
	// started is signalled at the start of each pass when set.
	started chan struct{}
}

func (f *fakeSampler) Execute(ctx context.Context) (usecases.FlowSamplePass, error) {
	f.passes.Add(1)
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	if f.block != nil {
		<-f.block
	}
	return usecases.FlowSamplePass{Sampled: 1, Raised: 1}, f.err
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The first pass runs at start, then one per interval, with no caller.
func TestFlowSampler_RunsAtStartThenEveryInterval(t *testing.T) {
	f := &fakeSampler{}
	s := schedule.NewFlowSampler(f, 20*time.Millisecond, slog.Default())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	waitFor(t, func() bool { return f.passes.Load() >= 3 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run after cancel = %v, want nil (a requested stop is clean)", err)
	}
}

// A failing pass is logged and the loop carries on.
func TestFlowSampler_PassErrorDoesNotStopTheLoop(t *testing.T) {
	f := &fakeSampler{err: errors.New("pool exploded\nforged line")}
	s := schedule.NewFlowSampler(f, 10*time.Millisecond, slog.Default())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()
	waitFor(t, func() bool { return f.passes.Load() >= 3 })
}

// Graceful shutdown: Run returns only after the in-flight pass has finished.
func TestFlowSampler_ShutdownWaitsForTheInFlightPass(t *testing.T) {
	f := &fakeSampler{block: make(chan struct{}), started: make(chan struct{}, 1)}
	s := schedule.NewFlowSampler(f, time.Hour, slog.Default())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	<-f.started
	cancel()
	select {
	case <-done:
		t.Fatal("Run returned while a pass was still in flight")
	case <-time.After(50 * time.Millisecond):
	}
	close(f.block)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after the in-flight pass finished")
	}
	if n := f.passes.Load(); n != 1 {
		t.Fatalf("passes = %d, want 1 (no new pass after the stop)", n)
	}
}

// A non-positive interval is a wiring bug: NewFlowSampler refuses it so the
// composition root can only start a sampler with a real tick.
func TestNewFlowSampler_RejectsNonPositiveInterval(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewFlowSampler(0) must panic")
		}
	}()
	schedule.NewFlowSampler(&fakeSampler{}, 0, slog.Default())
}

func TestFlowSampler_IntervalAccessor(t *testing.T) {
	if got := schedule.NewFlowSampler(&fakeSampler{}, 30*time.Second, nil).Interval(); got != 30*time.Second {
		t.Fatalf("Interval = %v", got)
	}
}

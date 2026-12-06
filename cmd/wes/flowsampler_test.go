package main

import (
	"bytes"
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/claudioed/wes-work-planning/internal/adapters/inbound/schedule"
	"github.com/claudioed/wes-work-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/pathcatalog"
)

// ADR-0057: FLOW_SAMPLER_INTERVAL (default 30s, 0 = off) and
// FLOW_SAMPLER_REASSERT_INTERVAL (default 15m, 0 = rising edge only).
func TestLoadFlowSamplerConfig(t *testing.T) {
	cases := []struct {
		name               string
		interval, reassert string
		wantI, wantR       time.Duration
	}{
		{"defaults", "", "", 30 * time.Second, 15 * time.Minute},
		{"tuned", "10s", "1h", 10 * time.Second, time.Hour},
		{"zero disables / edge only", "0", "0", 0, 0},
		{"garbage falls back", "soon", "-1m", 30 * time.Second, 15 * time.Minute},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(flowSamplerIntervalEnv, tc.interval)
			t.Setenv(flowSamplerReassertEnv, tc.reassert)
			got := loadFlowSamplerConfig()
			if got.interval != tc.wantI || got.reassert != tc.wantR {
				t.Fatalf("config = %+v, want interval %v reassert %v", got, tc.wantI, tc.wantR)
			}
		})
	}
}

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)) }

func TestBuildFlowSampler_DisabledIsNil(t *testing.T) {
	s, err := buildFlowSampler(flowSamplerConfig{}, repositories{}, nil, pathcatalog.New(nil), testLogger())
	if err != nil || s != nil {
		t.Fatalf("buildFlowSampler(interval 0) = %v, %v; want nil, nil", s, err)
	}
}

func TestBuildFlowSampler_PoolRepoMustListPaths(t *testing.T) {
	if _, err := buildFlowSampler(flowSamplerConfig{interval: time.Second}, repositories{}, nil, pathcatalog.New(nil), testLogger()); err == nil {
		t.Fatal("a pool repository that cannot list its paths must be a boot error")
	}
}

func TestBuildFlowSampler_EnabledUsesTheInterval(t *testing.T) {
	s, err := buildFlowSampler(flowSamplerConfig{interval: 45 * time.Second, reassert: time.Minute},
		repositories{pools: memory.NewWorkPoolRepo()}, nil, pathcatalog.New(nil), testLogger())
	if err != nil || s == nil || s.Interval() != 45*time.Second {
		t.Fatalf("buildFlowSampler = %v, %v", s, err)
	}
}

type countingSampler struct{ passes atomic.Int32 }

func (c *countingSampler) Execute(context.Context) (usecases.FlowSamplePass, error) {
	c.passes.Add(1)
	return usecases.FlowSamplePass{}, nil
}

// The sampler runs with the process (no caller) and its stop waits for Run
// to return; stopping twice is harmless; no sampler is a no-op.
func TestServing_StartFlowSampler(t *testing.T) {
	(&serving{}).startFlowSampler()(context.Background())

	c := &countingSampler{}
	s := &serving{logger: testLogger(), flowSampler: schedule.NewFlowSampler(c, 10*time.Millisecond, testLogger())}
	stop := s.startFlowSampler()
	deadline := time.Now().Add(2 * time.Second)
	for c.passes.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the flow sampler did not run on its own")
		}
		time.Sleep(5 * time.Millisecond)
	}
	stop(context.Background())
	after := c.passes.Load()
	time.Sleep(30 * time.Millisecond)
	if c.passes.Load() != after {
		t.Fatal("the flow sampler kept running after stop returned")
	}
	stop(context.Background())
}

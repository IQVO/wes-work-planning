package main

import (
	"context"
	"log/slog"
	"testing"
	"time"
)

func TestLoadPathBacklogConfig(t *testing.T) {
	tests := []struct {
		name, interval, window string
		want                   pathBacklogConfig
	}{
		{name: "off by default", want: pathBacklogConfig{interval: 0, window: 30 * time.Minute}},
		{name: "explicit zero", interval: "0", want: pathBacklogConfig{window: 30 * time.Minute}},
		{name: "malformed stays off", interval: "soon", window: "-1m", want: pathBacklogConfig{window: 30 * time.Minute}},
		{name: "on", interval: "1m", window: "1h", want: pathBacklogConfig{interval: time.Minute, window: time.Hour}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(pathBacklogIntervalEnv, tc.interval)
			t.Setenv(pathBacklogWindowEnv, tc.window)
			if got := loadPathBacklogConfig(); got != tc.want {
				t.Fatalf("config = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// With interval 0 nothing is built and nothing runs.
func TestBuildBacklogPublisher_Disabled(t *testing.T) {
	if p := buildBacklogPublisher(pathBacklogConfig{}, repositories{}, nil, slog.Default()); p != nil {
		t.Fatalf("publisher = %v, want none", p)
	}
	s := &serving{logger: slog.Default()}
	s.startSchedules()(context.Background())
}

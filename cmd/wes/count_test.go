package main

import (
	"context"
	"log/slog"
	"testing"
)

func TestLoadCountConfig(t *testing.T) {
	cases := []struct {
		name, mode, group, brokers string
		enabled, wantErr           bool
	}{
		{name: "unset is off"},
		{name: "off needs nothing", mode: " OFF "},
		{name: "kafka", mode: "kafka", group: "g", brokers: "b:9092", enabled: true},
		{name: "unknown mode", mode: "on", group: "g", brokers: "b:9092", wantErr: true},
		{name: "no group", mode: "kafka", brokers: "b:9092", wantErr: true},
		{name: "no brokers", mode: "kafka", group: "g", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{countModeEnv: tc.mode, countGroupEnv: tc.group}
			got, err := loadCountConfig(func(k string) string { return env[k] }, tc.brokers)
			if (err != nil) != tc.wantErr || got.enabled != tc.enabled {
				t.Fatalf("got %+v, %v", got, err)
			}
		})
	}
}

func TestCountConsumerOffStartsNothing(t *testing.T) {
	s := &serving{logger: slog.New(slog.DiscardHandler)}
	s.startCountConsumer()
	if s.stopCount != nil {
		t.Fatal("off must start no consumer")
	}
	s.stopCountConsumer(context.Background())
}

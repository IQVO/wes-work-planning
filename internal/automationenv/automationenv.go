// Package automationenv reads and validates the environment of the
// automation capacity wave (ADR-0052) once, for the three binaries that
// build ReleaseNextWork (cmd/wes, cmd/mcp, cmd/a2a). Every error names the
// variable.
package automationenv

import (
	"fmt"
	"strings"

	"github.com/claudioed/wes-work-planning/internal/application/ports"
	"github.com/claudioed/wes-work-planning/internal/application/usecases"
	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// The environment variables of ADR-0052.
const (
	ModeEnv   = "AUTOMATION_CAPACITY_MODE"
	GroupEnv  = "AUTOMATION_CAPACITY_CONSUMER_GROUP"
	FactorEnv = "AUTOMATION_OPEN_WORK_FACTOR"
)

// Settings is what the environment selected.
type Settings struct {
	Mode    automation.Mode
	Config  automation.Config
	GroupID string
}

// Enabled reports whether the capacity read model is used at all.
func (s Settings) Enabled() bool {
	return s.Mode == automation.ModeObserve || s.Mode == automation.ModeEnforce
}

// LoadForRelease reads only the mode and the factor: for the binaries that
// release work but never consume (cmd/mcp, cmd/a2a), which need neither the
// consumer group nor Kafka brokers for this feature.
func LoadForRelease(getenv func(string) string) (Settings, error) {
	mode, err := automation.ParseMode(getenv(ModeEnv))
	if err != nil {
		return Settings{}, fmt.Errorf("%s: %w", ModeEnv, err)
	}
	factor, err := automation.ParseFactor(getenv(FactorEnv))
	if err != nil {
		return Settings{}, fmt.Errorf("%s: %w", FactorEnv, err)
	}
	return Settings{Mode: mode, Config: automation.Config{OpenWorkFactor: factor}, GroupID: strings.TrimSpace(getenv(GroupEnv))}, nil
}

// Load validates the environment of the binary that also CONSUMES (cmd/wes).
// Mode defaults to off, which needs nothing else (the factor is still
// validated so a typo never hides until the flip). observe and enforce need
// the stable consumer group and KAFKA_BROKERS.
func Load(getenv func(string) string, kafkaBrokers string) (Settings, error) {
	s, err := LoadForRelease(getenv)
	if err != nil || !s.Enabled() {
		return s, err
	}
	if s.GroupID == "" {
		return Settings{}, fmt.Errorf("%s is required when %s=%s: a stable consumer group shared by every replica", GroupEnv, ModeEnv, s.Mode)
	}
	if strings.TrimSpace(kafkaBrokers) == "" {
		return Settings{}, fmt.Errorf("KAFKA_BROKERS is required when %s=%s", ModeEnv, s.Mode)
	}
	return s, nil
}

// Wire arms uc with the release rule when the mode is observe or enforce and
// returns uc unchanged for off, so all three binaries that build
// ReleaseNextWork (cmd/wes, cmd/mcp, cmd/a2a) enforce the same way.
func (s Settings) Wire(uc *usecases.ReleaseNextWork, source ports.AutomationCapacity, m ports.AutomationMetrics) *usecases.ReleaseNextWork {
	if !s.Enabled() {
		return uc
	}
	return uc.WithAutomation(source, s.Mode, s.Config, m)
}

package main

import (
	"fmt"

	"github.com/claudioed/wes-work-planning/internal/application/usecases"
)

// pickSourceModeEnv is PICK_SOURCE_MODE (ADR-0053): slotplan (default, today)
// or allocation. Only cmd/wes consumes OrderAllocated, so only it reads it.
const pickSourceModeEnv = "PICK_SOURCE_MODE"

func loadPickSourceMode(getenv func(string) string) (usecases.PickSourceMode, error) {
	m, err := usecases.ParsePickSourceMode(getenv(pickSourceModeEnv))
	if err != nil {
		return "", fmt.Errorf("%s: %w", pickSourceModeEnv, err)
	}
	return m, nil
}

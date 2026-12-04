package postgres

import (
	"encoding/json"
	"fmt"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
	"github.com/claudioed/wes-work-planning/internal/domain/release"
)

// bindingJSON is the stored form of one automation binding
// (work_pools.automation_bindings, migration 0018).
type bindingJSON struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// encodeBindings returns the JSONB value of a pool's bindings: nil (SQL NULL)
// for none, so every pool that never used the feature stays a NULL column.
func encodeBindings(bindings []automation.Binding) ([]byte, error) {
	if len(bindings) == 0 {
		return nil, nil
	}
	out := make([]bindingJSON, len(bindings))
	for i, b := range bindings {
		out[i] = bindingJSON{Kind: string(b.Kind), ID: b.ID}
	}
	return json.Marshal(out)
}

// restoreBindings rehydrates the stored bindings onto wp.
func restoreBindings(wp *release.WorkPool, raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	var stored []bindingJSON
	if err := json.Unmarshal(raw, &stored); err != nil {
		return fmt.Errorf("rehydrate work pool %q automation bindings: %w", wp.PathId().String(), err)
	}
	bindings := make([]automation.Binding, len(stored))
	for i, b := range stored {
		bindings[i] = automation.Binding{Kind: automation.Kind(b.Kind), ID: b.ID}
	}
	if _, err := wp.SetAutomationBindings(bindings); err != nil {
		return fmt.Errorf("rehydrate work pool %q automation bindings: %w", wp.PathId().String(), err)
	}
	return nil
}

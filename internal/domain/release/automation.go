package release

import (
	"errors"
	"fmt"
	"slices"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// MaxAutomationBindings bounds the subsystems one pool is bound to: a
// goods-to-person path leans on a handful (an AS/RS, a fleet, a station),
// never dozens.
const MaxAutomationBindings = 8

var (
	// ErrAutomationHeld is the refusal of ReleaseNext when a subsystem the
	// pool is bound to is UNAVAILABLE or saturated (ADR-0052). The concrete
	// error is an *AutomationHeldError naming the subsystem and the reason.
	ErrAutomationHeld = errors.New("pool is held by its automation subsystem")
	// ErrInvalidAutomationBinding rejects a binding with an unknown kind or
	// an empty id, or more than MaxAutomationBindings bindings.
	ErrInvalidAutomationBinding = errors.New("invalid automation binding")
)

// AutomationHeldError says which bound subsystem holds the pool and why. It
// matches ErrAutomationHeld under errors.Is.
type AutomationHeldError struct {
	Binding automation.Binding
	Reason  automation.Reason
}

func (e *AutomationHeldError) Error() string {
	return fmt.Sprintf("%s: %s is %s", ErrAutomationHeld, e.Binding.Key(), e.Reason)
}

func (e *AutomationHeldError) Is(target error) bool { return target == ErrAutomationHeld }

// AutomationBindings returns a copy of the subsystems this pool's work
// depends on (empty = never held by automation).
func (p *WorkPool) AutomationBindings() []automation.Binding {
	return slices.Clone(p.automationBindings)
}

// SetAutomationBindings replaces the pool's bindings: duplicates are dropped
// (first wins, order kept), every binding must name a known kind and a
// non-empty id, and at most MaxAutomationBindings are kept. It reports
// whether anything changed; on error the pool is untouched.
func (p *WorkPool) SetAutomationBindings(bindings []automation.Binding) (changed bool, err error) {
	// The bound applies to what the caller sent (the REST schema's maxItems),
	// before duplicates are dropped.
	if len(bindings) > MaxAutomationBindings {
		return false, fmt.Errorf("%w: %d bindings, at most %d", ErrInvalidAutomationBinding, len(bindings), MaxAutomationBindings)
	}
	next := make([]automation.Binding, 0, len(bindings))
	for _, b := range bindings {
		if _, err := automation.NewBinding(string(b.Kind), b.ID); err != nil {
			return false, fmt.Errorf("%w: %w", ErrInvalidAutomationBinding, err)
		}
		if !slices.Contains(next, b) {
			next = append(next, b)
		}
	}
	if slices.Equal(next, p.automationBindings) {
		return false, nil
	}
	if len(next) == 0 {
		next = nil
	}
	p.automationBindings = next
	return true, nil
}

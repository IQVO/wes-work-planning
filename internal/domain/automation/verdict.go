package automation

// Reason says why a pool is held.
type Reason string

const (
	ReasonUnavailable Reason = "UNAVAILABLE"
	ReasonSaturated   Reason = "SATURATED"
)

// Config carries the saturation multiple. OpenWorkFactor 0 turns the
// saturation rule off: only UNAVAILABLE holds.
type Config struct {
	OpenWorkFactor float64
}

// Decision is the verdict over a pool's bound subsystems. Held is false when
// work may be released; otherwise Binding and Reason name the first
// subsystem that holds it.
type Decision struct {
	Held    bool
	Binding Binding
	Reason  Reason
}

// Verdict applies the per-kind rule to the snapshots of a pool's bound
// subsystems (callers pass only rows that exist: a binding with no row is
// unknown and releases, fail open as in ADR-0013):
//
//   - UNAVAILABLE holds.
//   - AMR_FLEET and ASRS hold when open_work > factor*units_available.
//   - STATION holds when queue_depth > factor*max(buffer_limit, 1).
//   - DEGRADED never holds by status; the factor already scales with the
//     lower units_available.
//
// The multiple is applied per kind and never across kinds.
func Verdict(caps []Capacity, cfg Config) Decision {
	for _, c := range caps {
		if reason, held := holdReason(c, cfg); held {
			return Decision{Held: true, Binding: c.Binding(), Reason: reason}
		}
	}
	return Decision{}
}

func holdReason(c Capacity, cfg Config) (Reason, bool) {
	if c.Status == StatusUnavailable {
		return ReasonUnavailable, true
	}
	if cfg.OpenWorkFactor <= 0 {
		return "", false
	}
	switch c.Kind {
	case KindAMRFleet, KindASRS:
		return ReasonSaturated, float64(c.OpenWork) > cfg.OpenWorkFactor*float64(c.UnitsAvailable)
	case KindStation:
		return ReasonSaturated, float64(c.QueueDepth) > cfg.OpenWorkFactor*float64(max(c.BufferLimit, 1))
	}
	return "", false
}

// Package flowsignal is the owner-side edge trigger for a process path's
// flow alarms (ADR-0057).
//
// wes-work-planning samples every active path on a schedule and raises
// BacklogThresholdBreached, PathThrottled and LaborReassignmentFlagged
// itself. A PathLatches remembers, per path and per signal, whether the
// signal is currently raised and when it was last raised, so a breach that
// lasts many samples is raised ONCE on its rising edge (and again only after
// the optional reassert window), not on every sample. A cleared condition
// re-arms its latch. The caller-driven commands SampleBacklog and
// RebalanceDecision do not use latches and keep ADR-0037's per-call
// semantics.
package flowsignal

import (
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/shared"
)

// Kind is one of the three owner-sampled flow signals.
type Kind int

const (
	// BacklogBreached: the pool is over its alarm threshold.
	BacklogBreached Kind = iota
	// UpstreamThrottled: a flow-fed pool over its alarm threshold
	// (RebalanceDecision's ThrottleUpstream).
	UpstreamThrottled
	// LaborReassignment: a release-fed pool at its WIP limit with work
	// backlogged (RebalanceDecision's ReassignLabor).
	LaborReassignment

	kindCount = 3
)

// Kinds lists every signal, in the order their events are raised.
func Kinds() []Kind { return []Kind{BacklogBreached, UpstreamThrottled, LaborReassignment} }

// String is the name of the event the signal raises.
func (k Kind) String() string {
	if k == BacklogBreached {
		return "BacklogThresholdBreached"
	}
	if k == UpstreamThrottled {
		return "PathThrottled"
	}
	if k == LaborReassignment {
		return "LaborReassignmentFlagged"
	}
	return "Unknown"
}

func (k Kind) valid() bool { return k >= 0 && k < kindCount }

// event builds the domain event this signal raises for pathId at now.
func (k Kind) event(pathId shared.PathId, now time.Time) shared.DomainEvent {
	if k == BacklogBreached {
		return shared.NewBacklogThresholdBreached(pathId, now)
	}
	if k == UpstreamThrottled {
		return shared.NewPathThrottled(pathId, now)
	}
	return shared.NewLaborReassignmentFlagged(pathId, now)
}

// Latch is the edge-trigger memory of one signal on one path.
type Latch struct {
	active   bool
	raisedAt time.Time
}

// Inactive is a latch whose condition is not raised.
func Inactive() Latch { return Latch{} }

// ActiveSince is a raised latch last raised at raisedAt (rehydration).
func ActiveSince(raisedAt time.Time) Latch { return Latch{active: true, raisedAt: raisedAt} }

// Active reports whether the condition is currently raised.
func (l Latch) Active() bool { return l.active }

// RaisedAt is when the signal was last raised; zero when inactive.
func (l Latch) RaisedAt() time.Time { return l.raisedAt }

// Policy is how often a path is sampled and whether a sustained condition is
// raised again.
type Policy struct {
	minGap   time.Duration
	reassert time.Duration
}

// NewPolicy builds the sampling policy. interval is the sampler's tick: a
// path sampled less than half an interval ago is not due, which bounds the
// samples per interval however many replicas tick. reassert > 0 raises a
// still-active signal again once that long has passed since its last raise;
// 0 (or negative) raises only on the rising edge.
func NewPolicy(interval, reassert time.Duration) Policy {
	return Policy{minGap: max(interval/2, 0), reassert: max(reassert, 0)}
}

// MinGap is the least time between two samples of one path.
func (p Policy) MinGap() time.Duration { return p.minGap }

// Reassert is the reassert window; 0 means rising edge only.
func (p Policy) Reassert() time.Duration { return p.reassert }

// next is the edge trigger: it returns the latch after observing on at now
// and whether the signal must be raised.
func (p Policy) next(l Latch, on bool, now time.Time) (Latch, bool) {
	if !on {
		return Inactive(), false
	}
	if !l.active {
		return ActiveSince(now), true
	}
	if p.reassert > 0 && !now.Before(l.raisedAt.Add(p.reassert)) {
		return ActiveSince(now), true
	}
	return l, false
}

// Observation is what one sample of a path's pool found.
type Observation struct {
	BacklogBreached  bool
	ThrottleUpstream bool
	ReassignLabor    bool
}

func (o Observation) on(k Kind) bool {
	if k == BacklogBreached {
		return o.BacklogBreached
	}
	if k == UpstreamThrottled {
		return o.ThrottleUpstream
	}
	return o.ReassignLabor
}

// PathLatches is the sampling state of one path: when it was last sampled
// and one latch per signal.
type PathLatches struct {
	pathId    shared.PathId
	sampledAt time.Time
	latches   [kindCount]Latch
}

// NewPathLatches is a never-sampled path with every latch inactive.
func NewPathLatches(pathId shared.PathId) *PathLatches {
	return &PathLatches{pathId: pathId}
}

// RestorePathLatches rehydrates a path's sampling state. Unknown kinds are
// ignored; a kind absent from latches is inactive.
func RestorePathLatches(pathId shared.PathId, sampledAt time.Time, latches map[Kind]Latch) *PathLatches {
	p := &PathLatches{pathId: pathId, sampledAt: sampledAt}
	for k, l := range latches {
		if k.valid() {
			p.latches[k] = l
		}
	}
	return p
}

// PathId is the sampled path.
func (p *PathLatches) PathId() shared.PathId { return p.pathId }

// SampledAt is when the path was last sampled; zero when never.
func (p *PathLatches) SampledAt() time.Time { return p.sampledAt }

// Latch is the current latch of k; an unknown kind is inactive.
func (p *PathLatches) Latch(k Kind) Latch {
	if !k.valid() {
		return Inactive()
	}
	return p.latches[k]
}

// Due reports whether the path should be sampled at now under policy.
func (p *PathLatches) Due(now time.Time, policy Policy) bool {
	if p.sampledAt.IsZero() {
		return true
	}
	return !now.Before(p.sampledAt.Add(policy.minGap))
}

// Observe records a sample taken at now and returns the events it raises:
// one per signal on a rising edge or an elapsed reassert window, in Kinds()
// order. A signal whose condition is off is re-armed.
func (p *PathLatches) Observe(o Observation, now time.Time, policy Policy) []shared.DomainEvent {
	p.sampledAt = now
	var events []shared.DomainEvent
	for _, k := range Kinds() {
		next, raise := policy.next(p.latches[k], o.on(k), now)
		p.latches[k] = next
		if raise {
			events = append(events, k.event(p.pathId, now))
		}
	}
	return events
}

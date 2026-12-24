// Package automation holds the pure rule that decides whether a work pool
// may release goods-to-person work against the automation subsystem it is
// bound to (ADR-0052). It reads the last capacity snapshot of
// material-flow-control's SubsystemCapacityChanged and knows nothing of
// Kafka, SQL or the pool.
package automation

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// Kind is MFC's subsystem_kind.
type Kind string

const (
	KindAMRFleet Kind = "AMR_FLEET"
	KindASRS     Kind = "ASRS"
	KindStation  Kind = "STATION"
)

// Status is MFC's status enum.
type Status string

const (
	StatusAvailable   Status = "AVAILABLE"
	StatusDegraded    Status = "DEGRADED"
	StatusUnavailable Status = "UNAVAILABLE"
)

var (
	ErrUnknownKind    = errors.New("unknown automation subsystem kind")
	ErrUnknownStatus  = errors.New("unknown automation subsystem status")
	ErrInvalidBinding = errors.New("automation binding needs a subsystem id")
	ErrUnknownMode    = errors.New("unknown automation capacity mode")
	ErrInvalidFactor  = errors.New("automation open-work factor must be a finite number >= 0")
)

// ParseKind validates a subsystem_kind.
func ParseKind(s string) (Kind, error) {
	switch k := Kind(s); k {
	case KindAMRFleet, KindASRS, KindStation:
		return k, nil
	}
	return "", fmt.Errorf("%w: %q (want AMR_FLEET, ASRS or STATION)", ErrUnknownKind, s)
}

// ParseStatus validates a status.
func ParseStatus(s string) (Status, error) {
	switch st := Status(s); st {
	case StatusAvailable, StatusDegraded, StatusUnavailable:
		return st, nil
	}
	return "", fmt.Errorf("%w: %q", ErrUnknownStatus, s)
}

// Binding names one subsystem a pool's work depends on.
type Binding struct {
	Kind Kind
	ID   string
}

// NewBinding validates and builds a Binding.
func NewBinding(kind, id string) (Binding, error) {
	k, err := ParseKind(kind)
	if err != nil {
		return Binding{}, err
	}
	if strings.TrimSpace(id) == "" {
		return Binding{}, ErrInvalidBinding
	}
	return Binding{Kind: k, ID: id}, nil
}

// Key is MFC's subject and key form, "<subsystem_kind>/<subsystem_id>".
func (b Binding) Key() string { return string(b.Kind) + "/" + b.ID }

// Capacity is the last known snapshot of one subsystem. Counts mean
// different things per kind and are never summed across kinds.
type Capacity struct {
	Kind            Kind
	ID              string
	Status          Status
	UnitsTotal      int
	UnitsAvailable  int
	OpenWork        int
	CapacityPerHour int
	BufferLimit     int
	Occupied        int
	QueueDepth      int
	MeasuredAt      time.Time
}

// Binding is the subsystem this snapshot describes.
func (c Capacity) Binding() Binding { return Binding{Kind: c.Kind, ID: c.ID} }

// Mode is AUTOMATION_CAPACITY_MODE.
type Mode string

const (
	ModeOff     Mode = "off"
	ModeObserve Mode = "observe"
	ModeEnforce Mode = "enforce"
)

// ParseMode reads the mode; empty means off, matching the default.
func ParseMode(s string) (Mode, error) {
	switch m := Mode(strings.ToLower(strings.TrimSpace(s))); m {
	case "", ModeOff:
		return ModeOff, nil
	case ModeObserve, ModeEnforce:
		return m, nil
	}
	return ModeOff, fmt.Errorf("%w: %q (want off, observe or enforce)", ErrUnknownMode, s)
}

// ParseFactor reads AUTOMATION_OPEN_WORK_FACTOR; empty means 0 (saturation
// rule off, only UNAVAILABLE holds).
func ParseFactor(s string) (float64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		return 0, fmt.Errorf("%w: %q", ErrInvalidFactor, s)
	}
	return f, nil
}

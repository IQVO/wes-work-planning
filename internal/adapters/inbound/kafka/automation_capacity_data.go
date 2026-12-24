package kafka

import (
	"time"

	"github.com/claudioed/wes-work-planning/internal/domain/automation"
)

// subsystemCapacityChangedData is material-flow-control's
// SubsystemCapacityChanged payload (the CloudEvents `data` object), mirrored
// read-only from its apis/asyncapi.yaml. Every field is required by the
// pinned schema; the contract test asserts that, so adding a field here
// without MFC requiring it fails the build.
type subsystemCapacityChangedData struct {
	SubsystemKind   string    `json:"subsystem_kind"`
	SubsystemID     string    `json:"subsystem_id"`
	Status          string    `json:"status"`
	UnitsTotal      int       `json:"units_total"`
	UnitsAvailable  int       `json:"units_available"`
	OpenWork        int       `json:"open_work"`
	CapacityPerHour int       `json:"capacity_per_hour"`
	BufferLimit     int       `json:"buffer_limit"`
	Occupied        int       `json:"occupied"`
	QueueDepth      int       `json:"queue_depth"`
	MeasuredAt      time.Time `json:"measured_at"`
}

// toCapacity validates the enums and the subsystem id. A payload that fails
// is deterministic poison (a kind or status this contract version does not
// define): the consumer dead-letters it at once.
func (d subsystemCapacityChangedData) toCapacity() (automation.Capacity, error) {
	b, err := automation.NewBinding(d.SubsystemKind, d.SubsystemID)
	if err != nil {
		return automation.Capacity{}, err
	}
	status, err := automation.ParseStatus(d.Status)
	if err != nil {
		return automation.Capacity{}, err
	}
	return automation.Capacity{
		Kind: b.Kind, ID: b.ID, Status: status,
		UnitsTotal: d.UnitsTotal, UnitsAvailable: d.UnitsAvailable, OpenWork: d.OpenWork,
		CapacityPerHour: d.CapacityPerHour, BufferLimit: d.BufferLimit, Occupied: d.Occupied,
		QueueDepth: d.QueueDepth, MeasuredAt: d.MeasuredAt,
	}, nil
}

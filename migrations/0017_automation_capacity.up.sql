-- ADR-0052: read model of material-flow-control's SubsystemCapacityChanged,
-- one row per (subsystem_kind, subsystem_id), last write wins by measured_at.
-- Additive: a new table nothing reads until AUTOMATION_CAPACITY_MODE is
-- observe or enforce. No PII, no money.
CREATE TABLE automation_capacity (
    subsystem_kind    TEXT        NOT NULL,
    subsystem_id      TEXT        NOT NULL,
    status            TEXT        NOT NULL,
    units_total       INTEGER     NOT NULL,
    units_available   INTEGER     NOT NULL,
    open_work         INTEGER     NOT NULL,
    capacity_per_hour INTEGER     NOT NULL,
    buffer_limit      INTEGER     NOT NULL,
    occupied          INTEGER     NOT NULL,
    queue_depth       INTEGER     NOT NULL,
    measured_at       TIMESTAMPTZ NOT NULL,
    event_id          TEXT        NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (subsystem_kind, subsystem_id)
);

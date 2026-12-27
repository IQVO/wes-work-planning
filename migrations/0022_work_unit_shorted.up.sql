-- ADR-0062: a short pick ends a released work unit in state 'Shorted'.
ALTER TABLE work_units ADD COLUMN shorted_at TIMESTAMPTZ;

-- ADR-0057: the owner-side flow sampler's latches, one row per sampled path.
-- A NULL *_at column = that signal is not raised; a timestamp = raised, last
-- raised at that instant. sampled_at is the last sample. The sampler claims a
-- row with SELECT ... FOR UPDATE SKIP LOCKED inside the unit of work that also
-- writes the outbox rows, so two replicas never sample one path at once and a
-- latch only moves when its events commit. No FK to work_pools: an active path
-- can be claimed before its pool exists.
CREATE TABLE flow_signal_latches (
    path_id                  TEXT PRIMARY KEY,
    sampled_at               TIMESTAMPTZ NULL,
    backlog_breached_at      TIMESTAMPTZ NULL,
    path_throttled_at        TIMESTAMPTZ NULL,
    labor_reassignment_at    TIMESTAMPTZ NULL
);

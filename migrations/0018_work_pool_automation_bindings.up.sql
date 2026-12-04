-- ADR-0052: the automation subsystems a pool's work depends on, a JSON list of
-- {"kind": ..., "id": ...}. NULL (every existing row) = bound to nothing =
-- never held by automation, so release is unchanged until an operator binds a
-- pool through PUT /paths/{pathId}/pool.
ALTER TABLE work_pools ADD COLUMN automation_bindings JSONB NULL;

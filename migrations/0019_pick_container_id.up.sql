-- ADR-0053: the pick plan may name the container (tote) it is taken from, read
-- from order-management's OrderAllocated lines[].allocations when
-- PICK_SOURCE_MODE=allocation. Additive only: '' = none known, so every
-- existing row and every writer that predates it keeps working.
ALTER TABLE work_units ADD COLUMN pick_container_id TEXT NOT NULL DEFAULT '';

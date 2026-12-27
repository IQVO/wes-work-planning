-- ADR-0063: count work. Additive only; the SKU is the unit's sku column.
ALTER TABLE work_units ADD COLUMN count_task_id TEXT NOT NULL DEFAULT '';
ALTER TABLE work_units ADD COLUMN count_bin TEXT NOT NULL DEFAULT '';
ALTER TABLE work_units ADD COLUMN count_reason TEXT NOT NULL DEFAULT '';

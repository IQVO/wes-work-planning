-- COUNT rows have no older equivalent: a previous binary cannot read the kind.
DELETE FROM work_units WHERE work_kind = 'COUNT';
ALTER TABLE work_units
    DROP COLUMN IF EXISTS count_reason,
    DROP COLUMN IF EXISTS count_bin,
    DROP COLUMN IF EXISTS count_task_id;

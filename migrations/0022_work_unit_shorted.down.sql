-- A Shorted row has no older equivalent; Completed frees it the same way.
UPDATE work_units SET state = 'Completed', completed_at = shorted_at WHERE state = 'Shorted';
ALTER TABLE work_units DROP COLUMN IF EXISTS shorted_at;

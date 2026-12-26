-- ADR-0060: the version of the last backlog snapshot published per
-- (site, path). Rows are never deleted, so a version never restarts. open =
-- that snapshot carried open work, so a drain is still to be published.
CREATE TABLE path_backlog_publications (
    site_id     TEXT NOT NULL,
    path_id     TEXT NOT NULL,
    version     BIGINT NOT NULL DEFAULT 0,
    observed_at TIMESTAMPTZ NULL,
    open        BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (site_id, path_id)
);

-- The grouped backlog query and its completed-in-window count.
CREATE INDEX idx_work_units_open_backlog ON work_units (site_id, path_id, cpt)
    WHERE state IN ('Pending', 'Released');
CREATE INDEX idx_work_units_completed_window ON work_units (site_id, path_id, completed_at)
    WHERE state = 'Completed';

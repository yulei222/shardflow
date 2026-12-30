CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    total INTEGER NOT NULL,
    processed INTEGER NOT NULL DEFAULT 0 CHECK (typeof(processed) = 'integer' AND processed >= 0)
);

CREATE TABLE IF NOT EXISTS slices (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id INTEGER NOT NULL REFERENCES jobs(id),
    range_start INTEGER NOT NULL,
    range_end INTEGER NOT NULL,
    page_cursor TEXT NOT NULL DEFAULT '',
    item_id TEXT NOT NULL DEFAULT '',
    attempt INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('pending','running','succeeded','failed')),
    ready_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL DEFAULT 0,
    version INTEGER NOT NULL DEFAULT 0,
    processed INTEGER NOT NULL DEFAULT 0 CHECK (typeof(processed) = 'integer' AND processed >= 0),
    last_error TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS slices_due ON slices(status, ready_at, id);
CREATE INDEX IF NOT EXISTS slices_expiry ON slices(status, expires_at);
CREATE INDEX IF NOT EXISTS slices_job ON slices(job_id, id);

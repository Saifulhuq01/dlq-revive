-- Background redrive jobs: a whole partition or offset range, optionally filtered and dry-run.
CREATE TABLE IF NOT EXISTS redrive_job (
    id            UUID PRIMARY KEY,
    status        VARCHAR(16)  NOT NULL,
    dry_run       BOOLEAN      NOT NULL,
    created_by    VARCHAR(100) NOT NULL,
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    finished_at   TIMESTAMPTZ,
    cluster       VARCHAR(255) NOT NULL,
    source_topic  VARCHAR(255) NOT NULL,
    partitions    VARCHAR(1000),          -- comma-separated; NULL = all partitions
    from_offset   BIGINT,                 -- inclusive; NULL = earliest available
    to_offset     BIGINT,                 -- inclusive; NULL = end offset when the job started
    target_topic  VARCHAR(255) NOT NULL,
    expression    TEXT,
    filter        TEXT,
    total         BIGINT NOT NULL DEFAULT 0,
    scanned       BIGINT NOT NULL DEFAULT 0,
    produced      BIGINT NOT NULL DEFAULT 0,
    skipped       BIGINT NOT NULL DEFAULT 0,
    failed        BIGINT NOT NULL DEFAULT 0,
    filtered      BIGINT NOT NULL DEFAULT 0,
    error         TEXT,
    errors        TEXT,                   -- JSON array of the first failures
    samples       TEXT                    -- JSON array of dry-run before/after examples
);

CREATE INDEX IF NOT EXISTS idx_redrive_job_created ON redrive_job(created_at DESC);

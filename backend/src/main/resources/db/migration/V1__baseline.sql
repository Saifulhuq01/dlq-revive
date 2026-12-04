-- DLQ Revive — baseline schema.
-- Before Flyway, this file ran on every startup, so databases created by older versions
-- already contain some or all of it. Every statement is therefore idempotent, and Flyway is
-- configured with baseline-on-migrate + baseline-version 0 so this migration still runs (and
-- upgrades) such a database. New changes go in new V<n>__*.sql files, never here.

CREATE TABLE IF NOT EXISTS redrive_log (
    id BIGSERIAL PRIMARY KEY,
    topic VARCHAR(255) NOT NULL,
    partition INT NOT NULL,
    "offset" BIGINT NOT NULL,
    redriven_at TIMESTAMP NOT NULL DEFAULT NOW(),
    redriven_by VARCHAR(100) NOT NULL
);

-- Redrive state machine (one row per source message + target topic):
--   PENDING -> claimed, produce in progress (or the pod died mid-produce)
--   DONE    -> produced and acknowledged by Kafka; never redriven again
--   FAILED  -> produce failed; a later redrive may retry it
ALTER TABLE redrive_log ADD COLUMN IF NOT EXISTS target_topic VARCHAR(255) NOT NULL DEFAULT '';
ALTER TABLE redrive_log ADD COLUMN IF NOT EXISTS status VARCHAR(16) NOT NULL DEFAULT 'DONE';
ALTER TABLE redrive_log ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP NOT NULL DEFAULT NOW();
ALTER TABLE redrive_log ADD COLUMN IF NOT EXISTS last_error VARCHAR(1000);

-- Kafka topic ID of the source topic: a deleted-and-recreated topic restarts its offsets at 0,
-- so (topic name, offset) alone would wrongly match messages from the old topic.
ALTER TABLE redrive_log ADD COLUMN IF NOT EXISTS source_topic_id VARCHAR(64) NOT NULL DEFAULT '';

-- Key history: (topic, partition, offset) -> + target_topic -> + source_topic_id.
ALTER TABLE redrive_log DROP CONSTRAINT IF EXISTS redrive_log_topic_partition_offset_key;
DROP INDEX IF EXISTS idx_redrive_log_lookup;
DROP INDEX IF EXISTS uq_redrive_log_message_target;
CREATE UNIQUE INDEX IF NOT EXISTS uq_redrive_log_key
    ON redrive_log(topic, source_topic_id, partition, "offset", target_topic);

CREATE TABLE IF NOT EXISTS transform_templates (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(255) NOT NULL,
    expression TEXT NOT NULL,
    created_by VARCHAR(100) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit_trail (
    id BIGSERIAL PRIMARY KEY,
    action VARCHAR(50) NOT NULL,
    topic VARCHAR(255),
    message_count INT DEFAULT 0,
    "user" VARCHAR(100) NOT NULL,
    timestamp TIMESTAMP NOT NULL DEFAULT NOW(),
    session_id VARCHAR(255)
);

-- Indexes for common queries
CREATE INDEX IF NOT EXISTS idx_audit_trail_user ON audit_trail("user", timestamp);
CREATE INDEX IF NOT EXISTS idx_audit_trail_topic ON audit_trail(topic, timestamp);

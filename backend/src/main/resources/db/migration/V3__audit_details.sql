-- Richer audit entries: which cluster, the outcome of a redrive, and a free-text detail
-- (source topics, expression, error). message_count stays "messages requested".
ALTER TABLE audit_trail ADD COLUMN IF NOT EXISTS cluster  VARCHAR(255);
ALTER TABLE audit_trail ADD COLUMN IF NOT EXISTS produced INT;
ALTER TABLE audit_trail ADD COLUMN IF NOT EXISTS skipped  INT;
ALTER TABLE audit_trail ADD COLUMN IF NOT EXISTS failed   INT;
ALTER TABLE audit_trail ADD COLUMN IF NOT EXISTS detail   TEXT;

CREATE INDEX IF NOT EXISTS idx_audit_trail_time ON audit_trail(timestamp DESC);

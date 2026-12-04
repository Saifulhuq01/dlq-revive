-- Store instants, not wall-clock times. Existing values were written by a UTC JVM/session
-- (the Docker default), so they are interpreted as UTC.
ALTER TABLE redrive_log
    ALTER COLUMN redriven_at TYPE TIMESTAMPTZ USING redriven_at AT TIME ZONE 'UTC',
    ALTER COLUMN updated_at  TYPE TIMESTAMPTZ USING updated_at  AT TIME ZONE 'UTC';

ALTER TABLE transform_templates
    ALTER COLUMN created_at TYPE TIMESTAMPTZ USING created_at AT TIME ZONE 'UTC';

ALTER TABLE audit_trail
    ALTER COLUMN timestamp TYPE TIMESTAMPTZ USING timestamp AT TIME ZONE 'UTC';

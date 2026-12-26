CREATE TABLE IF NOT EXISTS ahub_executions (
    project_id TEXT NOT NULL,
    epoch TEXT NOT NULL CHECK (length(epoch) = 32),
    byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
    machine_id TEXT NOT NULL,
    attempt_sha256 TEXT NOT NULL CHECK (length(attempt_sha256) = 64),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at BIGINT NOT NULL,
    PRIMARY KEY (project_id, epoch, byte_offset),
    UNIQUE (project_id, attempt_sha256)
);

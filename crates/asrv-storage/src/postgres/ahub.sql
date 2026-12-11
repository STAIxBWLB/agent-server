CREATE TABLE IF NOT EXISTS ahub_events (
    project_id TEXT NOT NULL,
    epoch TEXT NOT NULL CHECK (length(epoch) = 32),
    byte_offset BIGINT NOT NULL CHECK (byte_offset >= 0),
    machine_id TEXT NOT NULL,
    at TEXT NOT NULL,
    kind TEXT NOT NULL,
    task_id BIGINT CHECK (task_id IS NULL OR task_id > 0),
    turn_id TEXT,
    pii BIGINT NOT NULL CHECK (pii IN (0, 1)),
    private BIGINT NOT NULL CHECK (private IN (0, 1)),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at BIGINT NOT NULL,
    PRIMARY KEY (project_id, epoch, byte_offset)
);
CREATE INDEX IF NOT EXISTS ahub_events_task ON ahub_events (project_id, task_id) WHERE task_id IS NOT NULL;
CREATE TABLE IF NOT EXISTS ahub_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (machine_id, source)
);

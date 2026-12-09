CREATE TABLE IF NOT EXISTS ares_links (
    study_id TEXT NOT NULL,
    row_type TEXT NOT NULL CHECK (row_type IN ('study', 'attempt', 'claim', 'edge', 'reference')),
    row_key TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    private BIGINT NOT NULL CHECK (private IN (0, 1)),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at BIGINT NOT NULL,
    PRIMARY KEY (study_id, row_type, row_key)
);
CREATE TABLE IF NOT EXISTS ares_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    study_id TEXT NOT NULL UNIQUE,
    cursor TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (machine_id, source)
);

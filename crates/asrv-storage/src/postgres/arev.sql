CREATE TABLE IF NOT EXISTS arev_reviews (
    project_id TEXT NOT NULL,
    packet_id TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    record_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    pr BIGINT CHECK (pr IS NULL OR pr > 0),
    verdict TEXT NOT NULL,
    at TEXT NOT NULL,
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at BIGINT NOT NULL,
    PRIMARY KEY (project_id, packet_id, head_sha, record_id)
);
CREATE TABLE IF NOT EXISTS arev_resolutions (
    project_id TEXT NOT NULL,
    finding_id TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    at TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    disposition TEXT NOT NULL,
    pr BIGINT CHECK (pr IS NULL OR pr > 0),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at BIGINT NOT NULL,
    PRIMARY KEY (project_id, finding_id, head_sha, at)
);
CREATE TABLE IF NOT EXISTS arev_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (machine_id, source)
);

CREATE TABLE IF NOT EXISTS adec_shadow_rows (
    machine_id TEXT NOT NULL,
    shadow_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    kind TEXT CHECK (kind IS NULL OR kind IN ('decision', 'route')),
    at TEXT,
    pii BIGINT CHECK (pii IS NULL OR pii IN (0, 1)),
    subject_id TEXT,
    choice TEXT,
    effort TEXT,
    margin TEXT,
    abstain BIGINT CHECK (abstain IS NULL OR abstain IN (0, 1)),
    fallback_applied BIGINT CHECK (fallback_applied IS NULL OR fallback_applied IN (0, 1)),
    proposal_sha256 TEXT CHECK (proposal_sha256 IS NULL OR length(proposal_sha256) = 64),
    row TEXT,
    outcome_label TEXT,
    outcome_at TEXT,
    outcome_sha256 TEXT CHECK (outcome_sha256 IS NULL OR length(outcome_sha256) = 64),
    ingested_at BIGINT NOT NULL,
    PRIMARY KEY (machine_id, shadow_id),
    CHECK ((kind IS NULL) = (proposal_sha256 IS NULL)),
    CHECK ((outcome_label IS NULL) = (outcome_sha256 IS NULL))
);
CREATE TABLE IF NOT EXISTS adec_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (machine_id, source)
);

CREATE TABLE IF NOT EXISTS ares_pending_owners (
    study_id TEXT PRIMARY KEY NOT NULL,
    machine_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0)
);
CREATE TABLE IF NOT EXISTS ares_takeovers (
    study_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    previous_machine_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    changed_at BIGINT NOT NULL,
    PRIMARY KEY (study_id, revision)
);

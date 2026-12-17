CREATE TABLE IF NOT EXISTS ahub_losses (
    project_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    epoch TEXT NOT NULL CHECK (length(epoch) = 32),
    from_offset BIGINT NOT NULL CHECK (from_offset >= 0),
    to_offset BIGINT NOT NULL CHECK (to_offset > from_offset),
    PRIMARY KEY (project_id, machine_id, epoch, from_offset, to_offset)
);

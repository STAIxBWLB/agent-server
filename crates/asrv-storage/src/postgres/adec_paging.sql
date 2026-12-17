CREATE TABLE IF NOT EXISTS adec_dataset_revisions (
    project_id TEXT PRIMARY KEY,
    revision BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS ahub_route_order ON ahub_events
    (project_id, (("row"::json ->> 'adecId') COLLATE "C"), epoch COLLATE "C", byte_offset)
    WHERE kind = 'route' AND ("row"::json ->> 'adecId') IS NOT NULL;
CREATE INDEX IF NOT EXISTS ahub_task_history ON ahub_events
    (project_id, machine_id, epoch, task_id, byte_offset) WHERE kind = 'task';
CREATE INDEX IF NOT EXISTS ahub_loss_end ON ahub_losses
    (project_id, machine_id, epoch, to_offset);

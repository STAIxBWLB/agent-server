use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    AhubConflict, AhubExecutionIngest, IngestReport, Result,
    ahub_execution::{ahub_execution_source, validate},
};

pub(super) const SCHEMA: &str = "
CREATE TABLE ahub_executions (
    project_id TEXT NOT NULL,
    epoch TEXT NOT NULL CHECK (length(epoch) = 32),
    byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0),
    machine_id TEXT NOT NULL,
    attempt_sha256 TEXT NOT NULL CHECK (length(attempt_sha256) = 64),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, epoch, byte_offset),
    UNIQUE (project_id, attempt_sha256)
) STRICT;
";

pub(super) fn ingest(
    db: &mut Connection,
    batch: &AhubExecutionIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let source = ahub_execution_source(batch.project_id);
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor
        && super::ahub::cursor(&tx, batch.machine_id, &source)?.as_deref() != advance.expected
    {
        return Err(AhubConflict::Cursor.into());
    }
    for row in batch.rows {
        let inserted = tx.execute(
            "INSERT INTO ahub_executions VALUES (?1,?2,?3,?4,?5,?6,?7,?8) ON CONFLICT DO NOTHING",
            params![
                batch.project_id,
                row.epoch,
                row.offset as i64,
                batch.machine_id,
                row.attempt_sha256,
                row.content_sha256,
                row.row,
                now
            ],
        )?;
        if inserted == 1 {
            report.uploaded += 1;
            continue;
        }
        let same: Option<bool> = tx
            .query_row(
                "SELECT content_sha256=?4 AND attempt_sha256=?5 FROM ahub_executions
                 WHERE project_id=?1 AND epoch=?2 AND byte_offset=?3",
                params![
                    batch.project_id,
                    row.epoch,
                    row.offset as i64,
                    row.content_sha256,
                    row.attempt_sha256
                ],
                |stored| stored.get(0),
            )
            .optional()?;
        // No row at this offset means that another observation holds the attempt.
        if same != Some(true) {
            return Err(AhubConflict::Row.into());
        }
        report.deduped += 1;
    }
    if let Some(advance) = &batch.cursor {
        super::ahub::advance(&tx, batch.machine_id, &source, advance.next, now)?;
    }
    tx.commit()?;
    Ok(report)
}

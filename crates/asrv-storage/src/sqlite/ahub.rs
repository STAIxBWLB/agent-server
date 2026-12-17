use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    AhubConflict, AhubDigestRow, AhubIngest, AhubLoss, IngestReport, Result,
    ahub::{AhubReplay, classify_ahub_replay, validate},
};

pub(super) const SCHEMA: &str = "
CREATE TABLE ahub_events (
    project_id TEXT NOT NULL,
    epoch TEXT NOT NULL CHECK (length(epoch) = 32),
    byte_offset INTEGER NOT NULL CHECK (byte_offset >= 0),
    machine_id TEXT NOT NULL,
    at TEXT NOT NULL,
    kind TEXT NOT NULL,
    task_id INTEGER CHECK (task_id IS NULL OR task_id > 0),
    turn_id TEXT,
    pii INTEGER NOT NULL CHECK (pii IN (0, 1)),
    private INTEGER NOT NULL CHECK (private IN (0, 1)),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, epoch, byte_offset)
) STRICT;
CREATE INDEX ahub_events_task ON ahub_events (project_id, task_id) WHERE task_id IS NOT NULL;
CREATE TABLE ahub_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (machine_id, source)
) STRICT;
";

pub(super) const LOSS_SCHEMA: &str = "
CREATE TABLE ahub_losses (
    project_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    epoch TEXT NOT NULL CHECK (length(epoch) = 32),
    from_offset INTEGER NOT NULL CHECK (from_offset >= 0),
    to_offset INTEGER NOT NULL CHECK (to_offset > from_offset),
    PRIMARY KEY (project_id, machine_id, epoch, from_offset, to_offset)
) STRICT;
";

pub(super) fn ingest(
    db: &mut Connection,
    batch: &AhubIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cursor FROM ahub_cursors WHERE machine_id=?1 AND source=?2",
                params![batch.machine_id, batch.source],
                |row| row.get(0),
            )
            .optional()?;
        if stored.as_deref() != advance.expected {
            return Err(AhubConflict::Cursor.into());
        }
    }
    for loss in batch.losses {
        tx.execute(
            "INSERT INTO ahub_losses (project_id,machine_id,epoch,from_offset,to_offset)
             VALUES (?1,?2,?3,?4,?5) ON CONFLICT DO NOTHING",
            params![
                batch.project_id,
                batch.machine_id,
                loss.epoch,
                loss.from as i64,
                loss.to as i64
            ],
        )?;
    }
    for event in batch.events {
        let offset = event.offset as i64;
        let prior: Option<(String, String)> = tx
            .query_row(
                "SELECT content_sha256, row FROM ahub_events
                 WHERE project_id=?1 AND epoch=?2 AND byte_offset=?3",
                params![batch.project_id, event.epoch, offset],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        match prior {
            Some((sha, _)) if sha == event.content_sha256 || event.legacy_sha256.contains(&sha) => {
                report.deduped += 1
            }
            Some((_, prior_row)) => match classify_ahub_replay(&prior_row, event.row) {
                AhubReplay::KeepStored => report.deduped += 1,
                AhubReplay::ReplaceStored => {
                    tx.execute(
                        "UPDATE ahub_events SET content_sha256=?1, row=?2
                         WHERE project_id=?3 AND epoch=?4 AND byte_offset=?5",
                        params![
                            event.content_sha256,
                            event.row,
                            batch.project_id,
                            event.epoch,
                            offset
                        ],
                    )?;
                    report.deduped += 1;
                }
                AhubReplay::Conflict => return Err(AhubConflict::Row.into()),
            },
            None => {
                tx.execute(
                    "INSERT INTO ahub_events VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
                    params![
                        batch.project_id,
                        event.epoch,
                        offset,
                        batch.machine_id,
                        event.at,
                        event.kind,
                        event.task_id.map(|id| id as i64),
                        event.turn_id,
                        event.pii,
                        event.private,
                        event.content_sha256,
                        event.row,
                        now
                    ],
                )?;
                report.uploaded += 1;
            }
        }
    }
    if let Some(advance) = &batch.cursor {
        tx.execute(
            "INSERT INTO ahub_cursors VALUES (?1,?2,?3,?4)
             ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
             updated_at=excluded.updated_at",
            params![batch.machine_id, batch.source, advance.next, now],
        )?;
    }
    tx.commit()?;
    Ok(report)
}

pub(super) fn cursor(db: &Connection, machine_id: &str, source: &str) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT cursor FROM ahub_cursors WHERE machine_id=?1 AND source=?2",
            params![machine_id, source],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn digest_rows(db: &Connection) -> Result<Vec<AhubDigestRow>> {
    let mut statement = db.prepare(
        "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,row
         FROM ahub_events
         WHERE kind IN ('task','usage')
         ORDER BY project_id,epoch,byte_offset",
    )?;
    let rows = statement.query_map([], event_row)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn losses(db: &Connection, project: &str) -> Result<Vec<(String, AhubLoss)>> {
    let mut statement = db.prepare(
        "SELECT machine_id,epoch,from_offset,to_offset FROM ahub_losses WHERE project_id=?1
         ORDER BY machine_id,epoch,from_offset,to_offset",
    )?;
    let rows = statement.query_map([project], |row| {
        Ok((
            row.get(0)?,
            AhubLoss {
                epoch: row.get(1)?,
                from: row.get::<_, i64>(2)? as u64,
                to: row.get::<_, i64>(3)? as u64,
            },
        ))
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn route_rows(db: &Connection, project: &str) -> Result<Vec<AhubDigestRow>> {
    let mut statement = db.prepare(
        "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,row
         FROM ahub_events
         WHERE project_id=?1 AND kind IN ('task','route')
         ORDER BY epoch,byte_offset",
    )?;
    let rows = statement.query_map([project], event_row)?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

fn event_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AhubDigestRow> {
    Ok(AhubDigestRow {
        project_id: row.get(0)?,
        machine_id: row.get(1)?,
        epoch: row.get(2)?,
        offset: row.get(3)?,
        at: row.get(4)?,
        kind: row.get(5)?,
        task_id: row.get(6)?,
        row: row.get(7)?,
    })
}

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

// A named generated column lets SQLite seek on the entire row-value key
// (an expression index alone only seeks on project_id). Replays can enrich
// the stored JSON with an ID, so derive the key from the current row.
pub(super) const PAGING_SCHEMA: &str = "
CREATE TABLE adec_dataset_revisions (
    project_id TEXT PRIMARY KEY,
    revision INTEGER NOT NULL
) STRICT;
ALTER TABLE ahub_events ADD COLUMN route_id TEXT GENERATED ALWAYS AS
    (CASE WHEN kind='route' THEN json_extract(row,'$.adecId') END) VIRTUAL;
CREATE INDEX ahub_route_order ON ahub_events(project_id,route_id,epoch,byte_offset)
    WHERE route_id IS NOT NULL;
CREATE INDEX ahub_task_history ON ahub_events(project_id,machine_id,epoch,task_id,byte_offset)
    WHERE kind='task';
CREATE INDEX ahub_loss_end ON ahub_losses(project_id,machine_id,epoch,to_offset);
";

pub(super) const SNAPSHOT_SCHEMA: &str = "
ALTER TABLE adec_dataset_revisions ADD COLUMN history_floor INTEGER NOT NULL DEFAULT 0;
ALTER TABLE ahub_events ADD COLUMN dataset_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE ahub_events ADD COLUMN added_fields TEXT;
ALTER TABLE ahub_losses ADD COLUMN dataset_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE adec_shadow_rows ADD COLUMN proposal_revision INTEGER NOT NULL DEFAULT 0;
ALTER TABLE adec_shadow_rows ADD COLUMN outcome_history TEXT NOT NULL DEFAULT '[]';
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
    let revision: i64 =
        tx.query_row(crate::ahub::NEXT_REVISION, [batch.project_id], |r| r.get(0))?;
    let mut changed = false;
    for loss in batch.losses {
        changed |= tx.execute(
            "INSERT INTO ahub_losses (project_id,machine_id,epoch,from_offset,to_offset,dataset_revision)
             VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT DO NOTHING",
            params![
                batch.project_id,
                batch.machine_id,
                loss.epoch,
                loss.from as i64,
                loss.to as i64,
                revision
            ],
        )? != 0;
    }
    for event in batch.events {
        let relevant = matches!(event.kind, "route" | "task");
        let offset = event.offset as i64;
        let prior: Option<(String, String, Option<String>)> = tx
            .query_row(
                "SELECT content_sha256, row, added_fields FROM ahub_events
                 WHERE project_id=?1 AND epoch=?2 AND byte_offset=?3",
                params![batch.project_id, event.epoch, offset],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;
        match prior {
            Some((sha, _, _))
                if sha == event.content_sha256 || event.legacy_sha256.contains(&sha) =>
            {
                report.deduped += 1
            }
            Some((_, prior_row, stamps)) => match classify_ahub_replay(&prior_row, event.row) {
                AhubReplay::KeepStored => report.deduped += 1,
                AhubReplay::ReplaceStored => {
                    let additions = if relevant {
                        Some(crate::ahub::record_additions(
                            stamps.as_deref(),
                            &prior_row,
                            event.row,
                            revision,
                        )?)
                    } else {
                        None
                    };
                    changed |= relevant;
                    tx.execute(
                        "UPDATE ahub_events SET content_sha256=?1, row=?2, added_fields=?6
                         WHERE project_id=?3 AND epoch=?4 AND byte_offset=?5",
                        params![
                            event.content_sha256,
                            event.row,
                            batch.project_id,
                            event.epoch,
                            offset,
                            additions
                        ],
                    )?;
                    report.deduped += 1;
                }
                AhubReplay::Conflict => return Err(AhubConflict::Row.into()),
            },
            None => {
                tx.execute(
                    "INSERT INTO ahub_events (project_id,epoch,byte_offset,machine_id,at,kind,task_id,
                turn_id,pii,private,content_sha256,row,ingested_at,dataset_revision)
                VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)",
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
                        now, revision
                    ],
                )?;
                changed |= relevant;
                report.uploaded += 1;
            }
        }
    }
    if let Some(advance) = &batch.cursor {
        self::advance(&tx, batch.machine_id, batch.source, advance.next, now)?;
    }
    if changed {
        tx.execute(crate::ahub::BUMP_DATASET, [batch.project_id])?;
    }
    tx.commit()?;
    Ok(report)
}

/// Move a cursor whose expected value the caller checked in the same transaction.
pub(super) fn advance(
    db: &Connection,
    machine_id: &str,
    source: &str,
    next: &str,
    now: i64,
) -> Result<()> {
    db.execute(
        "INSERT INTO ahub_cursors VALUES (?1,?2,?3,?4)
         ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
         updated_at=excluded.updated_at",
        params![machine_id, source, next, now],
    )?;
    Ok(())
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

pub(super) fn kind_page(
    db: &Connection,
    project: &str,
    kinds: &[&str],
    after: Option<(&str, i64)>,
    limit: usize,
) -> Result<Vec<AhubDigestRow>> {
    let (epoch, offset) = after.unwrap_or(("", -1));
    let mut statement = db.prepare_cached(
        "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,row
         FROM ahub_events
         WHERE project_id=?1 AND kind IN (SELECT value FROM json_each(?2))
           AND (epoch,byte_offset) > (?3,?4)
         ORDER BY epoch,byte_offset LIMIT ?5",
    )?;
    let rows = statement.query_map(
        params![
            project,
            serde_json::to_string(kinds)?,
            epoch,
            offset,
            i64::try_from(limit)?
        ],
        event_row,
    )?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

pub(super) fn route_page(
    db: &Connection,
    snapshot: crate::DatasetSnapshot<'_>,
    after: Option<&crate::AhubRouteKey>,
    limit: usize,
) -> Result<Vec<AhubDigestRow>> {
    let first = crate::AhubRouteKey::default();
    let key = after.unwrap_or(&first);
    let mut statement = db.prepare_cached(
        "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,row,added_fields
         FROM ahub_events WHERE project_id=?1 AND route_id IS NOT NULL
           AND dataset_revision<=?6 AND COALESCE(json_extract(added_fields,'$.adecId'),0)<=?6
           AND (route_id,epoch,byte_offset) > (?2,?3,?4)
         ORDER BY route_id,epoch,byte_offset LIMIT ?5",
    )?;
    let rows = statement.query_map(
        params![
            snapshot.project,
            key.id,
            key.epoch,
            key.offset,
            i64::try_from(limit)?,
            snapshot.revision
        ],
        |r| Ok((event_row(r)?, r.get::<_, Option<String>>(8)?)),
    )?;
    rows.map(|row| {
        let (event, stamps) = row?;
        event.at_revision(stamps.as_deref(), snapshot.revision)
    })
    .collect()
}

pub(super) fn task_page(
    db: &Connection,
    snapshot: crate::DatasetSnapshot<'_>,
    key: &crate::AhubTaskKey,
    after: i64,
    limit: usize,
) -> Result<Vec<AhubDigestRow>> {
    let mut statement = db.prepare_cached(
        "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,row,added_fields
         FROM ahub_events WHERE project_id=?1 AND machine_id=?2 AND epoch=?3
           AND task_id=?4 AND kind='task' AND byte_offset>?5 AND dataset_revision<=?7
         ORDER BY byte_offset LIMIT ?6",
    )?;
    let rows = statement.query_map(
        params![
            snapshot.project,
            key.machine,
            key.epoch,
            key.task_id,
            after,
            i64::try_from(limit)?,
            snapshot.revision
        ],
        |r| Ok((event_row(r)?, r.get::<_, Option<String>>(8)?)),
    )?;
    rows.map(|row| {
        let (event, stamps) = row?;
        event.at_revision(stamps.as_deref(), snapshot.revision)
    })
    .collect()
}

pub(super) fn loss_end(
    db: &Connection,
    snapshot: crate::DatasetSnapshot<'_>,
    machine: &str,
    epoch: &str,
) -> Result<u64> {
    Ok(db
        .prepare_cached(
            "SELECT COALESCE(MAX(to_offset),0) FROM ahub_losses
         WHERE project_id=?1 AND machine_id=?2 AND epoch=?3 AND dataset_revision<=?4",
        )?
        .query_row(
            params![snapshot.project, machine, epoch, snapshot.revision],
            |row| row.get::<_, i64>(0),
        )?
        .try_into()?)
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

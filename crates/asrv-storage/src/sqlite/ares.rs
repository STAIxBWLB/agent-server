use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    AresConflict, AresReport, AresSnapshot, AresStoredRow, Result,
    ares::{flag, lineage_edges, validate},
};

pub(super) const SCHEMA: &str = "
CREATE TABLE ares_links (
    study_id TEXT NOT NULL,
    row_type TEXT NOT NULL CHECK (row_type IN ('study', 'attempt', 'claim', 'edge', 'reference')),
    row_key TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    private INTEGER NOT NULL CHECK (private IN (0, 1)),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at INTEGER NOT NULL,
    PRIMARY KEY (study_id, row_type, row_key)
) STRICT;
CREATE TABLE ares_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    study_id TEXT NOT NULL UNIQUE,
    cursor TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (machine_id, source)
) STRICT;
";

pub(super) fn ingest(
    db: &mut Connection,
    batch: &AresSnapshot<'_>,
    now: i64,
) -> Result<AresReport> {
    validate(batch)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let advance = &batch.cursor;
    let stored: Option<(String, String, String, String, i64)> = tx
        .query_row(
            "SELECT study_id, machine_id, source, cursor, revision FROM ares_cursors
             WHERE study_id=?1 OR (machine_id=?2 AND source=?3) LIMIT 1",
            params![batch.study_id, batch.machine_id, advance.source],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()?;
    match stored {
        Some((study, machine, source, _, _))
            if study != batch.study_id
                || machine != batch.machine_id
                || source != advance.source =>
        {
            return Err(AresConflict::Ownership.into());
        }
        Some((_, _, _, cursor, revision))
            if Some(cursor.as_str()) == advance.expected && revision == advance.revision => {}
        None if advance.expected.is_none() && advance.revision == 0 => {}
        _ => return Err(AresConflict::Cursor.into()),
    }
    let revision = advance
        .revision
        .checked_add(1)
        .ok_or(AresConflict::Cursor)?;
    let written = tx.execute(
        "INSERT INTO ares_cursors (machine_id, source, study_id, cursor, revision, updated_at)
         VALUES (?1,?2,?3,?4,?5,?6)
         ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
         revision=excluded.revision, updated_at=excluded.updated_at
         WHERE ares_cursors.study_id=excluded.study_id",
        params![
            batch.machine_id,
            advance.source,
            batch.study_id,
            advance.next,
            revision,
            now
        ],
    )?;
    if written != 1 {
        return Err(AresConflict::Ownership.into());
    }
    let previous = rows(&tx, batch.study_id)?;
    let mut prior = std::collections::HashMap::new();
    {
        let mut stmt = tx.prepare(
            "SELECT row_type, row_key, content_sha256, private, machine_id FROM ares_links WHERE study_id=?1",
        )?;
        let rows = stmt.query_map(params![batch.study_id], |row| {
            Ok((
                (row.get::<_, String>(0)?, row.get::<_, String>(1)?),
                (
                    row.get::<_, String>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ),
            ))
        })?;
        for row in rows {
            let (key, value) = row?;
            prior.insert(key, value);
        }
    }
    let mut report = AresReport::default();
    for r in batch.rows {
        let key = (r.row_type.to_owned(), r.row_key.to_owned());
        match prior.remove(&key) {
            Some((sha, private, machine))
                if sha == r.content_sha256
                    && private == flag(r.private)
                    && machine == batch.machine_id =>
            {
                report.deduped += 1;
                continue;
            }
            _ => report.uploaded += 1,
        }
        tx.execute(
            "INSERT INTO ares_links VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
             ON CONFLICT(study_id, row_type, row_key) DO UPDATE SET machine_id=excluded.machine_id,
             private=excluded.private, content_sha256=excluded.content_sha256, row=excluded.row,
             ingested_at=excluded.ingested_at",
            params![
                batch.study_id,
                r.row_type,
                r.row_key,
                batch.machine_id,
                flag(r.private),
                r.content_sha256,
                r.row,
                now
            ],
        )?;
    }
    for (row_type, row_key) in prior.keys() {
        tx.execute(
            "DELETE FROM ares_links WHERE study_id=?1 AND row_type=?2 AND row_key=?3",
            params![batch.study_id, row_type, row_key],
        )?;
        report.removed += 1;
    }
    let stale = lineage_edges(
        batch.study_id,
        previous
            .iter()
            .filter(|row| row.row_type == "edge")
            .map(|row| row.row.as_str()),
    );
    let fresh = lineage_edges(
        batch.study_id,
        batch
            .rows
            .iter()
            .filter(|row| row.row_type == "edge")
            .map(|row| row.row),
    );
    for edge in stale.difference(&fresh) {
        super::lineage::delete(&tx, edge)?;
    }
    for edge in &fresh {
        super::lineage::upsert_in(&tx, edge)?;
    }
    tx.commit()?;
    Ok(report)
}

pub(super) fn cursor(
    db: &Connection,
    machine_id: &str,
    source: &str,
) -> Result<Option<(String, i64)>> {
    Ok(db
        .query_row(
            "SELECT cursor, revision FROM ares_cursors WHERE machine_id=?1 AND source=?2",
            params![machine_id, source],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?)
}

pub(super) fn rows(db: &Connection, study_id: &str) -> Result<Vec<AresStoredRow>> {
    let mut stmt = db.prepare(
        "SELECT row_type, row_key, machine_id, private, row FROM ares_links
         WHERE study_id=?1 ORDER BY row_type, row_key",
    )?;
    let rows = stmt.query_map(params![study_id], |row| {
        Ok(AresStoredRow {
            row_type: row.get(0)?,
            row_key: row.get(1)?,
            machine_id: row.get(2)?,
            private: row.get::<_, i64>(3)? == 1,
            row: row.get(4)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

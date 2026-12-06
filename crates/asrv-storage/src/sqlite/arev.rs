use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    ArevConflict, ArevIngest, IngestReport, Result,
    arev::{pr, validate},
};

pub(super) const SCHEMA: &str = "
CREATE TABLE arev_reviews (
    project_id TEXT NOT NULL,
    packet_id TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    record_id TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    pr INTEGER CHECK (pr IS NULL OR pr > 0),
    verdict TEXT NOT NULL,
    at TEXT NOT NULL,
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, packet_id, head_sha, record_id)
) STRICT;
CREATE TABLE arev_resolutions (
    project_id TEXT NOT NULL,
    finding_id TEXT NOT NULL,
    head_sha TEXT NOT NULL,
    at TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    disposition TEXT NOT NULL,
    pr INTEGER CHECK (pr IS NULL OR pr > 0),
    content_sha256 TEXT NOT NULL CHECK (length(content_sha256) = 64),
    row TEXT NOT NULL,
    ingested_at INTEGER NOT NULL,
    PRIMARY KEY (project_id, finding_id, head_sha, at)
) STRICT;
CREATE TABLE arev_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (machine_id, source)
) STRICT;
";

pub(super) fn ingest(
    db: &mut Connection,
    batch: &ArevIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cursor FROM arev_cursors WHERE machine_id=?1 AND source=?2",
                params![batch.machine_id, batch.source],
                |row| row.get(0),
            )
            .optional()?;
        if stored.as_deref() != advance.expected {
            return Err(ArevConflict::Cursor.into());
        }
    }
    for review in batch.reviews {
        let prior: Option<String> = tx
            .query_row(
                "SELECT content_sha256 FROM arev_reviews
                 WHERE project_id=?1 AND packet_id=?2 AND head_sha=?3 AND record_id=?4",
                params![
                    batch.project_id,
                    review.packet_id,
                    review.head_sha,
                    review.record_id
                ],
                |row| row.get(0),
            )
            .optional()?;
        match prior {
            Some(sha) if sha == review.content_sha256 => report.deduped += 1,
            Some(_) => return Err(ArevConflict::Row.into()),
            None => {
                tx.execute(
                    "INSERT INTO arev_reviews VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",
                    params![
                        batch.project_id,
                        review.packet_id,
                        review.head_sha,
                        review.record_id,
                        batch.machine_id,
                        pr(review.pr),
                        review.verdict,
                        review.at,
                        review.content_sha256,
                        review.row,
                        now
                    ],
                )?;
                report.uploaded += 1;
            }
        }
    }
    for resolution in batch.resolutions {
        let prior: Option<String> = tx
            .query_row(
                "SELECT content_sha256 FROM arev_resolutions
                 WHERE project_id=?1 AND finding_id=?2 AND head_sha=?3 AND at=?4",
                params![
                    batch.project_id,
                    resolution.finding_id,
                    resolution.head_sha,
                    resolution.at
                ],
                |row| row.get(0),
            )
            .optional()?;
        match prior {
            Some(sha) if sha == resolution.content_sha256 => report.deduped += 1,
            Some(_) => return Err(ArevConflict::Row.into()),
            None => {
                tx.execute(
                    "INSERT INTO arev_resolutions VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                    params![
                        batch.project_id,
                        resolution.finding_id,
                        resolution.head_sha,
                        resolution.at,
                        batch.machine_id,
                        resolution.disposition,
                        pr(resolution.pr),
                        resolution.content_sha256,
                        resolution.row,
                        now
                    ],
                )?;
                report.uploaded += 1;
            }
        }
    }
    if let Some(advance) = &batch.cursor {
        tx.execute(
            "INSERT INTO arev_cursors VALUES (?1,?2,?3,?4)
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
            "SELECT cursor FROM arev_cursors WHERE machine_id=?1 AND source=?2",
            params![machine_id, source],
            |row| row.get(0),
        )
        .optional()?)
}

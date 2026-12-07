use std::collections::HashMap;

use ::postgres::{GenericClient, Transaction};

use crate::{
    AresConflict, AresReport, AresSnapshot, AresStoredRow, Result,
    ares::{flag, lineage_edges, validate},
};

pub(super) fn ingest(
    tx: &mut Transaction<'_>,
    batch: &AresSnapshot<'_>,
    now: i64,
) -> Result<AresReport> {
    validate(batch)?;
    if let Some(advance) = &batch.cursor {
        let stored: Option<String> = tx
            .query_opt(
                "SELECT cursor FROM ares_cursors WHERE machine_id=$1 AND source=$2 FOR UPDATE",
                &[&batch.machine_id, &advance.source],
            )?
            .map(|row| row.get(0));
        if stored.as_deref() != advance.expected {
            return Err(AresConflict::Cursor.into());
        }
    }
    // Serialize snapshots of one study so the replace below sees a stable set.
    tx.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        &[&format!("ares:{}", batch.study_id)],
    )?;
    let previous = rows(tx, batch.study_id)?;
    let mut prior: HashMap<(String, String), (String, i64, String)> = tx
        .query(
            "SELECT row_type, row_key, content_sha256, private, machine_id FROM ares_links
             WHERE study_id=$1",
            &[&batch.study_id],
        )?
        .into_iter()
        .map(|r| ((r.get(0), r.get(1)), (r.get(2), r.get(3), r.get(4))))
        .collect();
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
            "INSERT INTO ares_links VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
             ON CONFLICT(study_id, row_type, row_key) DO UPDATE SET machine_id=excluded.machine_id,
             private=excluded.private, content_sha256=excluded.content_sha256, row=excluded.row,
             ingested_at=excluded.ingested_at",
            &[
                &batch.study_id,
                &r.row_type,
                &r.row_key,
                &batch.machine_id,
                &flag(r.private),
                &r.content_sha256,
                &r.row,
                &now,
            ],
        )?;
    }
    for (row_type, row_key) in prior.keys() {
        tx.execute(
            "DELETE FROM ares_links WHERE study_id=$1 AND row_type=$2 AND row_key=$3",
            &[&batch.study_id, row_type, row_key],
        )?;
        report.removed += 1;
    }
    if let Some(advance) = &batch.cursor {
        let written = tx.execute(
            "INSERT INTO ares_cursors VALUES ($1,$2,$3,$4)
             ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
             updated_at=excluded.updated_at WHERE ares_cursors.cursor IS NOT DISTINCT FROM $5",
            &[
                &batch.machine_id,
                &advance.source,
                &advance.next,
                &now,
                &advance.expected,
            ],
        )?;
        if written != 1 {
            return Err(AresConflict::Cursor.into());
        }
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
        super::lineage::delete(tx, edge)?;
    }
    for edge in &fresh {
        super::lineage::upsert(tx, edge)?;
    }
    Ok(report)
}

pub(super) fn cursor(
    db: &mut impl GenericClient,
    machine_id: &str,
    source: &str,
) -> Result<Option<String>> {
    Ok(db
        .query_opt(
            "SELECT cursor FROM ares_cursors WHERE machine_id=$1 AND source=$2",
            &[&machine_id, &source],
        )?
        .map(|row| row.get(0)))
}

pub(super) fn rows(db: &mut impl GenericClient, study_id: &str) -> Result<Vec<AresStoredRow>> {
    Ok(db
        .query(
            "SELECT row_type, row_key, machine_id, private, row FROM ares_links
             WHERE study_id=$1 ORDER BY row_type, row_key",
            &[&study_id],
        )?
        .into_iter()
        .map(|row| AresStoredRow {
            row_type: row.get(0),
            row_key: row.get(1),
            machine_id: row.get(2),
            private: row.get::<_, i64>(3) == 1,
            row: row.get(4),
        })
        .collect())
}

use ::postgres::{GenericClient, Transaction};

use crate::{
    ArevConflict, ArevIngest, IngestReport, Result,
    arev::{pr, validate},
};

pub(super) fn ingest(
    tx: &mut Transaction<'_>,
    batch: &ArevIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        // Serialize collectors of one source; a missing row is fenced by the primary key.
        let stored: Option<String> = tx
            .query_opt(
                "SELECT cursor FROM arev_cursors WHERE machine_id=$1 AND source=$2 FOR UPDATE",
                &[&batch.machine_id, &batch.source],
            )?
            .map(|row| row.get(0));
        if stored.as_deref() != advance.expected {
            return Err(ArevConflict::Cursor.into());
        }
    }
    for review in batch.reviews {
        let inserted = tx.execute(
            "INSERT INTO arev_reviews VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
             ON CONFLICT DO NOTHING",
            &[
                &batch.project_id,
                &review.packet_id,
                &review.head_sha,
                &review.record_id,
                &batch.machine_id,
                &pr(review.pr),
                &review.verdict,
                &review.at,
                &review.content_sha256,
                &review.row,
                &now,
            ],
        )?;
        if inserted == 1 {
            report.uploaded += 1;
            continue;
        }
        let sha: String = tx
            .query_one(
                "SELECT content_sha256 FROM arev_reviews
                 WHERE project_id=$1 AND packet_id=$2 AND head_sha=$3 AND record_id=$4",
                &[
                    &batch.project_id,
                    &review.packet_id,
                    &review.head_sha,
                    &review.record_id,
                ],
            )?
            .get(0);
        if sha != review.content_sha256 {
            return Err(ArevConflict::Row.into());
        }
        report.deduped += 1;
    }
    for resolution in batch.resolutions {
        let inserted = tx.execute(
            "INSERT INTO arev_resolutions VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
             ON CONFLICT DO NOTHING",
            &[
                &batch.project_id,
                &resolution.finding_id,
                &resolution.head_sha,
                &resolution.at,
                &batch.machine_id,
                &resolution.disposition,
                &pr(resolution.pr),
                &resolution.content_sha256,
                &resolution.row,
                &now,
            ],
        )?;
        if inserted == 1 {
            report.uploaded += 1;
            continue;
        }
        let sha: String = tx
            .query_one(
                "SELECT content_sha256 FROM arev_resolutions
                 WHERE project_id=$1 AND finding_id=$2 AND head_sha=$3 AND at=$4",
                &[
                    &batch.project_id,
                    &resolution.finding_id,
                    &resolution.head_sha,
                    &resolution.at,
                ],
            )?
            .get(0);
        if sha != resolution.content_sha256 {
            return Err(ArevConflict::Row.into());
        }
        report.deduped += 1;
    }
    if let Some(advance) = &batch.cursor {
        let written = tx.execute(
            "INSERT INTO arev_cursors VALUES ($1,$2,$3,$4)
             ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
             updated_at=excluded.updated_at WHERE arev_cursors.cursor IS NOT DISTINCT FROM $5",
            &[
                &batch.machine_id,
                &batch.source,
                &advance.next,
                &now,
                &advance.expected,
            ],
        )?;
        if written != 1 {
            return Err(ArevConflict::Cursor.into());
        }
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
            "SELECT cursor FROM arev_cursors WHERE machine_id=$1 AND source=$2",
            &[&machine_id, &source],
        )?
        .map(|row| row.get(0)))
}

use ::postgres::Transaction;

use crate::{
    AhubConflict, AhubExecutionIngest, IngestReport, Result,
    ahub_execution::{ahub_execution_source, validate},
};

pub(super) fn ingest(
    tx: &mut Transaction<'_>,
    batch: &AhubExecutionIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let source = ahub_execution_source(batch.project_id);
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        super::ahub::expect_cursor(tx, batch.machine_id, &source, advance.expected)?;
    }
    for row in batch.rows {
        let offset = row.offset as i64;
        let inserted = tx.execute(
            "INSERT INTO ahub_executions VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING",
            &[
                &batch.project_id,
                &row.epoch,
                &offset,
                &batch.machine_id,
                &row.attempt_sha256,
                &row.content_sha256,
                &row.row,
                &now,
            ],
        )?;
        if inserted == 1 {
            report.uploaded += 1;
            continue;
        }
        let same = tx
            .query_opt(
                "SELECT content_sha256=$4 AND attempt_sha256=$5 FROM ahub_executions
                 WHERE project_id=$1 AND epoch=$2 AND byte_offset=$3",
                &[
                    &batch.project_id,
                    &row.epoch,
                    &offset,
                    &row.content_sha256,
                    &row.attempt_sha256,
                ],
            )?
            .map(|stored| stored.get(0));
        // No row at this offset means that another observation holds the attempt.
        if same != Some(true) {
            return Err(AhubConflict::Row.into());
        }
        report.deduped += 1;
    }
    if let Some(advance) = &batch.cursor {
        super::ahub::advance(tx, batch.machine_id, &source, advance, now)?;
    }
    Ok(report)
}

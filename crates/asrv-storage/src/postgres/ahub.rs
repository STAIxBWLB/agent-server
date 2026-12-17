use ::postgres::{GenericClient, Transaction};

use crate::{
    AhubConflict, AhubDigestRow, AhubIngest, AhubLoss, IngestReport, Result,
    ahub::{AhubReplay, classify_ahub_replay, validate},
};

pub(super) fn ingest(
    tx: &mut Transaction<'_>,
    batch: &AhubIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        // Serialize collectors of one source; a missing row is fenced by the primary key.
        let stored: Option<String> = tx
            .query_opt(
                "SELECT cursor FROM ahub_cursors WHERE machine_id=$1 AND source=$2 FOR UPDATE",
                &[&batch.machine_id, &batch.source],
            )?
            .map(|row| row.get(0));
        if stored.as_deref() != advance.expected {
            return Err(AhubConflict::Cursor.into());
        }
    }
    for loss in batch.losses {
        tx.execute(
            "INSERT INTO ahub_losses (project_id,machine_id,epoch,from_offset,to_offset)
             VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING",
            &[
                &batch.project_id,
                &batch.machine_id,
                &loss.epoch,
                &(loss.from as i64),
                &(loss.to as i64),
            ],
        )?;
    }
    for event in batch.events {
        let offset = event.offset as i64;
        let task_id = event.task_id.map(|id| id as i64);
        let (pii, private) = (i64::from(event.pii), i64::from(event.private));
        let inserted = tx.execute(
            "INSERT INTO ahub_events VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
             ON CONFLICT DO NOTHING",
            &[
                &batch.project_id,
                &event.epoch,
                &offset,
                &batch.machine_id,
                &event.at,
                &event.kind,
                &task_id,
                &event.turn_id,
                &pii,
                &private,
                &event.content_sha256,
                &event.row,
                &now,
            ],
        )?;
        if inserted == 1 {
            report.uploaded += 1;
            continue;
        }
        let prior = tx.query_one(
            "SELECT content_sha256, \"row\" FROM ahub_events
                 WHERE project_id=$1 AND epoch=$2 AND byte_offset=$3 FOR UPDATE",
            &[&batch.project_id, &event.epoch, &offset],
        )?;
        let sha: String = prior.get(0);
        if sha != event.content_sha256 && !event.legacy_sha256.contains(&sha) {
            let stored_row: String = prior.get(1);
            match classify_ahub_replay(&stored_row, event.row) {
                AhubReplay::KeepStored => {}
                AhubReplay::ReplaceStored => {
                    tx.execute(
                        "UPDATE ahub_events SET content_sha256=$1, \"row\"=$2
                         WHERE project_id=$3 AND epoch=$4 AND byte_offset=$5",
                        &[
                            &event.content_sha256,
                            &event.row,
                            &batch.project_id,
                            &event.epoch,
                            &offset,
                        ],
                    )?;
                }
                AhubReplay::Conflict => return Err(AhubConflict::Row.into()),
            }
        }
        report.deduped += 1;
    }
    if let Some(advance) = &batch.cursor {
        let written = tx.execute(
            "INSERT INTO ahub_cursors VALUES ($1,$2,$3,$4)
             ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
             updated_at=excluded.updated_at WHERE ahub_cursors.cursor IS NOT DISTINCT FROM $5",
            &[
                &batch.machine_id,
                &batch.source,
                &advance.next,
                &now,
                &advance.expected,
            ],
        )?;
        if written != 1 {
            return Err(AhubConflict::Cursor.into());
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
            "SELECT cursor FROM ahub_cursors WHERE machine_id=$1 AND source=$2",
            &[&machine_id, &source],
        )?
        .map(|row| row.get(0)))
}

pub(super) fn digest_rows(db: &mut impl GenericClient) -> Result<Vec<AhubDigestRow>> {
    Ok(db
        .query(
            "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,\"row\"
             FROM ahub_events
             WHERE kind IN ('task','usage')
             ORDER BY project_id,epoch,byte_offset",
            &[],
        )?
        .into_iter()
        .map(event_row)
        .collect())
}

pub(super) fn losses(
    db: &mut impl GenericClient,
    project: &str,
) -> Result<Vec<(String, AhubLoss)>> {
    Ok(db
        .query(
            "SELECT machine_id,epoch,from_offset,to_offset FROM ahub_losses WHERE project_id=$1
         ORDER BY machine_id,epoch,from_offset,to_offset",
            &[&project],
        )?
        .into_iter()
        .map(|row| {
            (
                row.get(0),
                AhubLoss {
                    epoch: row.get(1),
                    from: row.get::<_, i64>(2) as u64,
                    to: row.get::<_, i64>(3) as u64,
                },
            )
        })
        .collect())
}

pub(super) fn route_rows(db: &mut impl GenericClient, project: &str) -> Result<Vec<AhubDigestRow>> {
    Ok(db
        .query(
            "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,\"row\"
         FROM ahub_events
         WHERE project_id=$1 AND kind IN ('task','route')
         ORDER BY epoch,byte_offset",
            &[&project],
        )?
        .into_iter()
        .map(event_row)
        .collect())
}

fn event_row(row: ::postgres::Row) -> AhubDigestRow {
    AhubDigestRow {
        project_id: row.get(0),
        machine_id: row.get(1),
        epoch: row.get(2),
        offset: row.get(3),
        at: row.get(4),
        kind: row.get(5),
        task_id: row.get(6),
        row: row.get(7),
    }
}

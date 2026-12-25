use ::postgres::{GenericClient, Transaction};

use crate::{
    AhubConflict, AhubCursorAdvance, AhubDigestRow, AhubIngest, AhubLoss, IngestReport, Result,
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
        expect_cursor(tx, batch.machine_id, batch.source, advance.expected)?;
    }
    let revision: i64 = tx
        .query_one(crate::ahub::NEXT_REVISION, &[&batch.project_id])?
        .get(0);
    let mut changed = false;
    for loss in batch.losses {
        changed |= tx.execute(
            "INSERT INTO ahub_losses (project_id,machine_id,epoch,from_offset,to_offset,dataset_revision)
             VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING",
            &[
                &batch.project_id,
                &batch.machine_id,
                &loss.epoch,
                &(loss.from as i64),
                &(loss.to as i64),
                &revision,
            ],
        )? != 0;
    }
    for event in batch.events {
        let relevant = matches!(event.kind, "route" | "task");
        let offset = event.offset as i64;
        let task_id = event.task_id.map(|id| id as i64);
        let (pii, private) = (i64::from(event.pii), i64::from(event.private));
        let inserted = tx.execute(
            "INSERT INTO ahub_events (project_id,epoch,byte_offset,machine_id,at,kind,task_id,
                turn_id,pii,private,content_sha256,row,ingested_at,dataset_revision)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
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
                &revision,
            ],
        )?;
        if inserted == 1 {
            changed |= relevant;
            report.uploaded += 1;
            continue;
        }
        let prior = tx.query_one(
            "SELECT content_sha256, \"row\", added_fields FROM ahub_events
                 WHERE project_id=$1 AND epoch=$2 AND byte_offset=$3 FOR UPDATE",
            &[&batch.project_id, &event.epoch, &offset],
        )?;
        let sha: String = prior.get(0);
        if sha != event.content_sha256 && !event.legacy_sha256.contains(&sha) {
            let stored_row: String = prior.get(1);
            match classify_ahub_replay(&stored_row, event.row) {
                AhubReplay::KeepStored => {}
                AhubReplay::ReplaceStored => {
                    let additions = if relevant {
                        Some(crate::ahub::record_additions(
                            prior.get::<_, Option<&str>>(2),
                            &stored_row,
                            event.row,
                            revision,
                        )?)
                    } else {
                        None
                    };
                    changed |= relevant;
                    tx.execute(
                        "UPDATE ahub_events SET content_sha256=$1, \"row\"=$2, added_fields=$6
                         WHERE project_id=$3 AND epoch=$4 AND byte_offset=$5",
                        &[
                            &event.content_sha256,
                            &event.row,
                            &batch.project_id,
                            &event.epoch,
                            &offset,
                            &additions,
                        ],
                    )?;
                }
                AhubReplay::Conflict => return Err(AhubConflict::Row.into()),
            }
        }
        report.deduped += 1;
    }
    if let Some(advance) = &batch.cursor {
        self::advance(tx, batch.machine_id, batch.source, advance, now)?;
    }
    if changed {
        tx.execute(crate::ahub::BUMP_DATASET, &[&batch.project_id])?;
    }
    Ok(report)
}

/// Serialize collectors of one source; a missing row is fenced by the primary key.
pub(super) fn expect_cursor(
    tx: &mut Transaction<'_>,
    machine_id: &str,
    source: &str,
    expected: Option<&str>,
) -> Result<()> {
    let stored: Option<String> = tx
        .query_opt(
            "SELECT cursor FROM ahub_cursors WHERE machine_id=$1 AND source=$2 FOR UPDATE",
            &[&machine_id, &source],
        )?
        .map(|row| row.get(0));
    if stored.as_deref() != expected {
        return Err(AhubConflict::Cursor.into());
    }
    Ok(())
}

pub(super) fn advance(
    tx: &mut Transaction<'_>,
    machine_id: &str,
    source: &str,
    advance: &AhubCursorAdvance<'_>,
    now: i64,
) -> Result<()> {
    let written = tx.execute(
        "INSERT INTO ahub_cursors VALUES ($1,$2,$3,$4)
         ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
         updated_at=excluded.updated_at WHERE ahub_cursors.cursor IS NOT DISTINCT FROM $5",
        &[&machine_id, &source, &advance.next, &now, &advance.expected],
    )?;
    if written != 1 {
        return Err(AhubConflict::Cursor.into());
    }
    Ok(())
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

pub(super) fn kind_page(
    db: &mut impl GenericClient,
    project: &str,
    kinds: &[&str],
    after: Option<(&str, i64)>,
    limit: usize,
) -> Result<Vec<AhubDigestRow>> {
    let (epoch, offset) = after.unwrap_or(("", -1));
    // The page order is the primary key's, so it keeps the column's collation.
    Ok(db
        .query(
            "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,\"row\"
             FROM ahub_events
             WHERE project_id=$1 AND kind=ANY($2) AND (epoch,byte_offset) > ($3,$4)
             ORDER BY epoch,byte_offset LIMIT $5",
            &[&project, &kinds, &epoch, &offset, &i64::try_from(limit)?],
        )?
        .into_iter()
        .map(event_row)
        .collect())
}

pub(super) fn route_page(
    db: &mut impl GenericClient,
    snapshot: crate::DatasetSnapshot<'_>,
    after: Option<&crate::AhubRouteKey>,
    limit: usize,
) -> Result<Vec<AhubDigestRow>> {
    let first = crate::AhubRouteKey::default();
    let key = after.unwrap_or(&first);
    db.query(
        r#"SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,"row",added_fields
           FROM ahub_events WHERE project_id=$1 AND kind='route' AND ("row"::json ->> 'adecId') IS NOT NULL
             AND dataset_revision<=$6 AND COALESCE((added_fields::json ->> 'adecId')::bigint,0)<=$6
             AND (("row"::json ->> 'adecId') COLLATE "C",epoch COLLATE "C",byte_offset) > ($2,$3,$4)
           ORDER BY ("row"::json ->> 'adecId') COLLATE "C",epoch COLLATE "C",byte_offset LIMIT $5"#,
        &[
            &snapshot.project, &key.id, &key.epoch, &key.offset,
            &i64::try_from(limit)?, &snapshot.revision,
        ],
    )?
    .into_iter()
    .map(|r| {
        let stamps: Option<String> = r.get(8);
        event_row(r).at_revision(stamps.as_deref(), snapshot.revision)
    })
    .collect()
}

pub(super) fn task_page(
    db: &mut impl GenericClient,
    snapshot: crate::DatasetSnapshot<'_>,
    key: &crate::AhubTaskKey,
    after: i64,
    limit: usize,
) -> Result<Vec<AhubDigestRow>> {
    db.query(
        "SELECT project_id,machine_id,epoch,byte_offset,at,kind,task_id,\"row\",added_fields
         FROM ahub_events WHERE project_id=$1 AND machine_id=$2 AND epoch=$3
           AND task_id=$4 AND kind='task' AND byte_offset>$5 AND dataset_revision<=$7
         ORDER BY byte_offset LIMIT $6",
        &[
            &snapshot.project,
            &key.machine,
            &key.epoch,
            &key.task_id,
            &after,
            &i64::try_from(limit)?,
            &snapshot.revision,
        ],
    )?
    .into_iter()
    .map(|r| {
        let stamps: Option<String> = r.get(8);
        event_row(r).at_revision(stamps.as_deref(), snapshot.revision)
    })
    .collect()
}

pub(super) fn loss_end(
    db: &mut impl GenericClient,
    snapshot: crate::DatasetSnapshot<'_>,
    machine: &str,
    epoch: &str,
) -> Result<u64> {
    let end: i64 = db
        .query_one(
            "SELECT COALESCE(MAX(to_offset),0) FROM ahub_losses
         WHERE project_id=$1 AND machine_id=$2 AND epoch=$3 AND dataset_revision<=$4",
            &[&snapshot.project, &machine, &epoch, &snapshot.revision],
        )?
        .get(0);
    Ok(end.try_into()?)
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

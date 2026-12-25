use ::postgres::{GenericClient, Transaction};

use crate::{
    AdecConflict, AdecIngest, AdecShadow, IngestReport, Result,
    adec::{StoredOutcome, flag, validate},
};

pub(super) fn ingest(
    tx: &mut Transaction<'_>,
    batch: &AdecIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        let stored: Option<String> = tx
            .query_opt(
                "SELECT cursor FROM adec_cursors WHERE machine_id=$1 AND source=$2 FOR UPDATE",
                &[&batch.machine_id, &batch.source],
            )?
            .map(|row| row.get(0));
        if stored.as_deref() != advance.expected {
            return Err(AdecConflict::Cursor.into());
        }
    }
    let revision: i64 = tx
        .query_one(crate::ahub::NEXT_REVISION, &[&batch.project_id])?
        .get(0);
    let mut floor = 0;
    for p in batch.proposals {
        let prior = tx.query_opt(
            "SELECT project_id, proposal_sha256 FROM adec_shadow_rows
             WHERE machine_id=$1 AND shadow_id=$2 FOR UPDATE",
            &[&batch.machine_id, &p.shadow_id],
        )?;
        let prior: Option<(String, Option<String>)> = prior.map(|r| (r.get(0), r.get(1)));
        match prior {
            Some((project, _)) if project != batch.project_id => {
                return Err(AdecConflict::Row.into());
            }
            Some((_, Some(sha))) if sha == p.content_sha256 || p.legacy_sha256.contains(&sha) => {
                report.deduped += 1
            }
            Some((_, Some(_))) => return Err(AdecConflict::Row.into()),
            Some((_, None)) => {
                tx.execute(
                    "UPDATE adec_shadow_rows SET kind=$3, at=$4, pii=$5, subject_id=$6, choice=$7,
                     effort=$8, margin=$9, abstain=$10, fallback_applied=$11, proposal_sha256=$12,
                     row=$13, proposal_revision=$14 WHERE machine_id=$1 AND shadow_id=$2",
                    &[
                        &batch.machine_id,
                        &p.shadow_id,
                        &p.kind,
                        &p.at,
                        &flag(p.pii),
                        &p.subject_id,
                        &p.choice,
                        &p.effort,
                        &p.margin,
                        &flag(p.abstain),
                        &flag(p.fallback_applied),
                        &p.content_sha256,
                        &p.row,
                        &revision,
                    ],
                )?;
                report.uploaded += 1;
            }
            None => {
                let inserted = tx.execute(
                    "INSERT INTO adec_shadow_rows (machine_id, shadow_id, project_id, kind, at, pii,
                     subject_id, choice, effort, margin, abstain, fallback_applied, proposal_sha256,
                     row, ingested_at, proposal_revision)
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
                     ON CONFLICT DO NOTHING",
                    &[
                        &batch.machine_id,
                        &p.shadow_id,
                        &batch.project_id,
                        &p.kind,
                        &p.at,
                        &flag(p.pii),
                        &p.subject_id,
                        &p.choice,
                        &p.effort,
                        &p.margin,
                        &flag(p.abstain),
                        &flag(p.fallback_applied),
                        &p.content_sha256,
                        &p.row,
                        &now,
                        &revision,
                    ],
                )?;
                // A concurrent writer won the insert; let the caller retry and compare.
                if inserted != 1 {
                    return Err(AdecConflict::Row.into());
                }
                report.uploaded += 1;
            }
        }
    }
    for o in batch.outcomes {
        let prior = tx.query_opt(
            "SELECT project_id, outcome_at, outcome_sha256, outcome_label,
                    CASE WHEN kind='route' AND proposal_revision < $3 THEN outcome_history END
             FROM adec_shadow_rows
             WHERE machine_id=$1 AND shadow_id=$2 FOR UPDATE",
            &[&batch.machine_id, &o.shadow_id, &revision],
        )?;
        let prior = prior.map(|r| StoredOutcome {
            project: r.get(0),
            at: r.get(1),
            sha: r.get(2),
            label: r.get(3),
            history: r.get(4),
        });
        match prior {
            Some(StoredOutcome { project, .. }) if project != batch.project_id => {
                return Err(AdecConflict::Row.into());
            }
            Some(StoredOutcome {
                at: Some(at),
                sha: Some(sha),
                ..
            }) if at.as_str() >= o.at => {
                if at == o.at && sha != o.content_sha256 && !o.legacy_sha256.contains(&sha) {
                    return Err(AdecConflict::Row.into());
                }
                report.deduped += 1;
            }
            Some(prior) => {
                let history = match prior.history {
                    Some(history) => crate::adec::record_label(
                        &history,
                        prior.label,
                        o.label,
                        revision,
                        &mut floor,
                    )?,
                    None => "[]".to_owned(),
                };
                tx.execute(
                    "UPDATE adec_shadow_rows SET outcome_label=$3, outcome_at=$4, outcome_sha256=$5, outcome_history=$6
                     WHERE machine_id=$1 AND shadow_id=$2",
                    &[
                        &batch.machine_id,
                        &o.shadow_id,
                        &o.label,
                        &o.at,
                        &o.content_sha256,
                        &history,
                    ],
                )?;
                report.uploaded += 1;
            }
            None => {
                let inserted = tx.execute(
                    "INSERT INTO adec_shadow_rows (machine_id, shadow_id, project_id, outcome_label,
                     outcome_at, outcome_sha256, ingested_at) VALUES ($1,$2,$3,$4,$5,$6,$7)
                     ON CONFLICT DO NOTHING",
                    &[
                        &batch.machine_id,
                        &o.shadow_id,
                        &batch.project_id,
                        &o.label,
                        &o.at,
                        &o.content_sha256,
                        &now,
                    ],
                )?;
                if inserted != 1 {
                    return Err(AdecConflict::Row.into());
                }
                report.uploaded += 1;
            }
        }
    }
    if let Some(advance) = &batch.cursor {
        let written = tx.execute(
            "INSERT INTO adec_cursors VALUES ($1,$2,$3,$4)
             ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
             updated_at=excluded.updated_at WHERE adec_cursors.cursor IS NOT DISTINCT FROM $5",
            &[
                &batch.machine_id,
                &batch.source,
                &advance.next,
                &now,
                &advance.expected,
            ],
        )?;
        if written != 1 {
            return Err(AdecConflict::Cursor.into());
        }
    }
    if report.uploaded > 0 {
        tx.execute(crate::ahub::BUMP_DATASET, &[&batch.project_id])?;
    }
    if floor > 0 {
        tx.execute(crate::ahub::ADVANCE_FLOOR, &[&floor, &batch.project_id])?;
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
            "SELECT cursor FROM adec_cursors WHERE machine_id=$1 AND source=$2",
            &[&machine_id, &source],
        )?
        .map(|row| row.get(0)))
}

pub(super) fn shadow(
    db: &mut impl GenericClient,
    machine_id: &str,
    shadow_id: &str,
    snapshot: Option<crate::DatasetSnapshot<'_>>,
) -> Result<Option<AdecShadow>> {
    let Some(row) = db.query_opt(
        "SELECT project_id, kind, pii, subject_id, choice, effort, margin, abstain,
                    fallback_applied, outcome_label, proposal_revision, outcome_history
             FROM adec_shadow_rows WHERE machine_id=$1 AND shadow_id=$2",
        &[&machine_id, &shadow_id],
    )?
    else {
        return Ok(None);
    };
    AdecShadow {
        project_id: row.get(0),
        kind: row.get(1),
        pii: row.get::<_, Option<i64>>(2).map(|v| v == 1),
        subject_id: row.get(3),
        choice: row.get(4),
        effort: row.get(5),
        margin: row.get(6),
        abstain: row.get::<_, Option<i64>>(7).map(|v| v == 1),
        fallback_applied: row.get::<_, Option<i64>>(8).map(|v| v == 1),
        outcome_label: row.get(9),
    }
    .at_snapshot(snapshot, row.get(10), row.get(11))
}

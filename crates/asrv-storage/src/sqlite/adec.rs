use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    AdecConflict, AdecIngest, IngestReport, Result,
    adec::{StoredOutcome, flag, validate},
};

pub(super) const SCHEMA: &str = "
CREATE TABLE adec_shadow_rows (
    machine_id TEXT NOT NULL,
    shadow_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    kind TEXT CHECK (kind IS NULL OR kind IN ('decision', 'route')),
    at TEXT,
    pii INTEGER CHECK (pii IS NULL OR pii IN (0, 1)),
    subject_id TEXT,
    choice TEXT,
    effort TEXT,
    margin TEXT,
    abstain INTEGER CHECK (abstain IS NULL OR abstain IN (0, 1)),
    fallback_applied INTEGER CHECK (fallback_applied IS NULL OR fallback_applied IN (0, 1)),
    proposal_sha256 TEXT CHECK (proposal_sha256 IS NULL OR length(proposal_sha256) = 64),
    row TEXT,
    outcome_label TEXT,
    outcome_at TEXT,
    outcome_sha256 TEXT CHECK (outcome_sha256 IS NULL OR length(outcome_sha256) = 64),
    ingested_at INTEGER NOT NULL,
    PRIMARY KEY (machine_id, shadow_id),
    CHECK ((kind IS NULL) = (proposal_sha256 IS NULL)),
    CHECK ((outcome_label IS NULL) = (outcome_sha256 IS NULL))
) STRICT;
CREATE TABLE adec_cursors (
    machine_id TEXT NOT NULL,
    source TEXT NOT NULL,
    cursor TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (machine_id, source)
) STRICT;
";

pub(super) fn ingest(
    db: &mut Connection,
    batch: &AdecIngest<'_>,
    now: i64,
) -> Result<IngestReport> {
    validate(batch)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut report = IngestReport::default();
    if let Some(advance) = &batch.cursor {
        let stored: Option<String> = tx
            .query_row(
                "SELECT cursor FROM adec_cursors WHERE machine_id=?1 AND source=?2",
                params![batch.machine_id, batch.source],
                |row| row.get(0),
            )
            .optional()?;
        if stored.as_deref() != advance.expected {
            return Err(AdecConflict::Cursor.into());
        }
    }
    let revision: i64 =
        tx.query_row(crate::ahub::NEXT_REVISION, [batch.project_id], |r| r.get(0))?;
    let mut floor = 0;
    for p in batch.proposals {
        let prior: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT project_id, proposal_sha256 FROM adec_shadow_rows
                 WHERE machine_id=?1 AND shadow_id=?2",
                params![batch.machine_id, p.shadow_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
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
                    "UPDATE adec_shadow_rows SET kind=?3, at=?4, pii=?5, subject_id=?6, choice=?7,
                     effort=?8, margin=?9, abstain=?10, fallback_applied=?11, proposal_sha256=?12,
                     row=?13, proposal_revision=?14 WHERE machine_id=?1 AND shadow_id=?2",
                    params![
                        batch.machine_id,
                        p.shadow_id,
                        p.kind,
                        p.at,
                        flag(p.pii),
                        p.subject_id,
                        p.choice,
                        p.effort,
                        p.margin,
                        flag(p.abstain),
                        flag(p.fallback_applied),
                        p.content_sha256,
                        p.row,
                        revision
                    ],
                )?;
                report.uploaded += 1;
            }
            None => {
                tx.execute(
                    "INSERT INTO adec_shadow_rows (machine_id, shadow_id, project_id, kind, at, pii,
                     subject_id, choice, effort, margin, abstain, fallback_applied, proposal_sha256,
                     row, ingested_at, proposal_revision)
                     VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
                    params![
                        batch.machine_id,
                        p.shadow_id,
                        batch.project_id,
                        p.kind,
                        p.at,
                        flag(p.pii),
                        p.subject_id,
                        p.choice,
                        p.effort,
                        p.margin,
                        flag(p.abstain),
                        flag(p.fallback_applied),
                        p.content_sha256,
                        p.row,
                        now,
                        revision
                    ],
                )?;
                report.uploaded += 1;
            }
        }
    }
    for o in batch.outcomes {
        let prior = tx
            .query_row(
                "SELECT project_id, outcome_at, outcome_sha256, outcome_label,
                    CASE WHEN kind='route' AND proposal_revision < ?3 THEN outcome_history END
             FROM adec_shadow_rows
                 WHERE machine_id=?1 AND shadow_id=?2",
                params![batch.machine_id, o.shadow_id, revision],
                |row| {
                    Ok(StoredOutcome {
                        project: row.get(0)?,
                        at: row.get(1)?,
                        sha: row.get(2)?,
                        label: row.get(3)?,
                        history: row.get(4)?,
                    })
                },
            )
            .optional()?;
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
                // The same label again, or an older one superseded by a later relabel.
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
                    "UPDATE adec_shadow_rows SET outcome_label=?3, outcome_at=?4, outcome_sha256=?5, outcome_history=?6
                     WHERE machine_id=?1 AND shadow_id=?2",
                    params![
                        batch.machine_id,
                        o.shadow_id,
                        o.label,
                        o.at,
                        o.content_sha256,
                        history
                    ],
                )?;
                report.uploaded += 1;
            }
            None => {
                tx.execute(
                    "INSERT INTO adec_shadow_rows (machine_id, shadow_id, project_id, outcome_label,
                     outcome_at, outcome_sha256, ingested_at) VALUES (?1,?2,?3,?4,?5,?6,?7)",
                    params![
                        batch.machine_id,
                        o.shadow_id,
                        batch.project_id,
                        o.label,
                        o.at,
                        o.content_sha256,
                        now
                    ],
                )?;
                report.uploaded += 1;
            }
        }
    }
    if let Some(advance) = &batch.cursor {
        tx.execute(
            "INSERT INTO adec_cursors VALUES (?1,?2,?3,?4)
             ON CONFLICT(machine_id, source) DO UPDATE SET cursor=excluded.cursor,
             updated_at=excluded.updated_at",
            params![batch.machine_id, batch.source, advance.next, now],
        )?;
    }
    if report.uploaded > 0 {
        tx.execute(crate::ahub::BUMP_DATASET, [batch.project_id])?;
    }
    if floor > 0 {
        tx.execute(crate::ahub::ADVANCE_FLOOR, params![floor, batch.project_id])?;
    }
    tx.commit()?;
    Ok(report)
}

pub(super) fn cursor(db: &Connection, machine_id: &str, source: &str) -> Result<Option<String>> {
    Ok(db
        .query_row(
            "SELECT cursor FROM adec_cursors WHERE machine_id=?1 AND source=?2",
            params![machine_id, source],
            |row| row.get(0),
        )
        .optional()?)
}

/// Content-free fields of one stored shadow, for tests and later analytics.
pub(super) fn shadow(
    db: &Connection,
    machine_id: &str,
    shadow_id: &str,
    snapshot: Option<crate::DatasetSnapshot<'_>>,
) -> Result<Option<crate::AdecShadow>> {
    let prior = db
        .query_row(
            "SELECT project_id, kind, pii, subject_id, choice, effort, margin, abstain,
                    fallback_applied, outcome_label, proposal_revision, outcome_history
             FROM adec_shadow_rows WHERE machine_id=?1 AND shadow_id=?2",
            params![machine_id, shadow_id],
            |row| {
                Ok((
                    crate::AdecShadow {
                        project_id: row.get(0)?,
                        kind: row.get(1)?,
                        pii: row.get::<_, Option<i64>>(2)?.map(|v| v == 1),
                        subject_id: row.get(3)?,
                        choice: row.get(4)?,
                        effort: row.get(5)?,
                        margin: row.get(6)?,
                        abstain: row.get::<_, Option<i64>>(7)?.map(|v| v == 1),
                        fallback_applied: row.get::<_, Option<i64>>(8)?.map(|v| v == 1),
                        outcome_label: row.get(9)?,
                    },
                    row.get::<_, i64>(10)?,
                    row.get::<_, String>(11)?,
                ))
            },
        )
        .optional()?;
    match prior {
        Some((shadow, revision, history)) => shadow.at_snapshot(snapshot, revision, &history),
        None => Ok(None),
    }
}

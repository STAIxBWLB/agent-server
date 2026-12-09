use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    CaptureSession, DISTILL_SESSION, JobFinish, JobLease, NewProposal, ProposalError, Result,
};

pub(super) fn ingest(db: &mut Connection, session: &CaptureSession, now: i64) -> Result<bool> {
    if session.rows.is_empty() {
        return Ok(false);
    }
    let payload = serde_json::to_string(session)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let job = tx
        .query_row(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
         VALUES (?1,?2,'queued',?3,3) ON CONFLICT(dedupe_key) DO NOTHING RETURNING id",
            params![session.key()?, DISTILL_SESSION, now],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    if let Some(id) = job {
        tx.execute(
            "INSERT INTO distill_jobs VALUES (?1,?2)",
            params![id, payload],
        )?;
        for row in &session.rows {
            tx.execute(
                "INSERT INTO capture_sources VALUES (?1,?2,?3,?4)",
                params![id, session.project, row.id, row.sha256],
            )?;
        }
    }
    tx.commit()?;
    Ok(job.is_some())
}

pub(super) fn input(db: &Connection, lease: &JobLease, now: i64) -> Result<Option<CaptureSession>> {
    let payload = db
        .query_row(
            "SELECT d.capture FROM distill_jobs d JOIN jobs j ON j.id=d.job_id
         WHERE j.id=?1 AND j.attempts=?2 AND j.leased_until>?3 AND j.kind=?4 AND j.state='leased'",
            params![lease.id, lease.attempt, now, DISTILL_SESSION],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    Ok(payload.as_deref().map(serde_json::from_str).transpose()?)
}

pub(super) fn finish(
    db: &mut Connection,
    lease: &JobLease,
    proposals: &[NewProposal],
    now: i64,
) -> Result<JobFinish> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(session) = input(&tx, lease, now)? else {
        return Ok(JobFinish::LeaseLost);
    };
    if !session.binds(proposals) {
        return Err(ProposalError::Invalid.into());
    }
    for proposal in proposals {
        super::proposals::insert_in_transaction(&tx, proposal)?;
    }
    tx.execute(
        "UPDATE distill_jobs SET capture=NULL WHERE job_id=?1",
        [lease.id],
    )?;
    tx.execute(
        "UPDATE jobs SET state='completed',leased_until=NULL,error_class=NULL,enrichment_error_class=NULL WHERE id=?1",
        [lease.id],
    )?;
    tx.commit()?;
    Ok(JobFinish::Completed)
}

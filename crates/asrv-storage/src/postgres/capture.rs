use super::*;
use crate::{CaptureSession, DISTILL_SESSION};

pub(super) fn ingest(client: &mut Client, session: &CaptureSession, now: i64) -> Result<bool> {
    if session.rows.is_empty() {
        return Ok(false);
    }
    let payload = serde_json::to_string(session)?;
    let mut tx = client.transaction()?;
    let job = tx
        .query_opt(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
         VALUES ($1,$2,'queued',$3,3) ON CONFLICT(dedupe_key) DO NOTHING RETURNING id",
            &[&session.key()?, &DISTILL_SESSION, &now],
        )?
        .map(|row| row.get::<_, i64>(0));
    if let Some(id) = job {
        tx.execute("INSERT INTO distill_jobs VALUES ($1,$2)", &[&id, &payload])?;
        for row in &session.rows {
            tx.execute(
                "INSERT INTO capture_sources VALUES ($1,$2,$3,$4)",
                &[&id, &session.project, &row.id, &row.sha256],
            )?;
        }
    }
    tx.commit()?;
    Ok(job.is_some())
}

fn read(
    db: &mut impl ::postgres::GenericClient,
    lease: &JobLease,
    now: i64,
    lock: bool,
) -> Result<Option<CaptureSession>> {
    let query = "SELECT d.capture FROM distill_jobs d JOIN jobs j ON j.id=d.job_id
         WHERE j.id=$1 AND j.attempts=$2 AND j.leased_until>$3 AND j.kind=$4 AND j.state='leased'";
    let locked;
    let query = if lock {
        locked = format!("{query} FOR UPDATE OF j");
        &locked
    } else {
        query
    };
    let payload = db
        .query_opt(
            query,
            &[&lease.id, &i64::from(lease.attempt), &now, &DISTILL_SESSION],
        )?
        .and_then(|row| row.get::<_, Option<String>>(0));
    Ok(payload.as_deref().map(serde_json::from_str).transpose()?)
}

pub(super) fn input(
    client: &mut Client,
    lease: &JobLease,
    now: i64,
) -> Result<Option<CaptureSession>> {
    read(client, lease, now, false)
}

pub(super) fn finish(
    client: &mut Client,
    lease: &JobLease,
    proposals: &[NewProposal],
    now: i64,
) -> Result<JobFinish> {
    let mut tx = client.transaction()?;
    let Some(session) = read(&mut tx, lease, now, true)? else {
        return Ok(JobFinish::LeaseLost);
    };
    if !session.binds(proposals) {
        return Err(crate::ProposalError::Invalid.into());
    }
    for proposal in proposals {
        super::proposals::insert(&mut tx, proposal)?;
    }
    tx.execute(
        "UPDATE distill_jobs SET capture=NULL WHERE job_id=$1",
        &[&lease.id],
    )?;
    tx.execute(
        "UPDATE jobs SET state='completed',leased_until=NULL,error_class=NULL,enrichment_error_class=NULL WHERE id=$1",
        &[&lease.id],
    )?;
    tx.commit()?;
    Ok(JobFinish::Completed)
}

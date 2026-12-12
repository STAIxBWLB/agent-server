use super::*;

pub(super) fn enqueue(client: &mut Client, job: NewJob<'_>, now: i64) -> Result<i64> {
    Ok(client
        .query_one(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
         VALUES ($1,$2,'queued',$3,$4)
         ON CONFLICT(dedupe_key) DO UPDATE SET dedupe_key=excluded.dedupe_key RETURNING id",
            &[
                &job.dedupe_key,
                &job.kind,
                &now,
                &i64::from(job.max_attempts),
            ],
        )?
        .get(0))
}

pub(super) fn lease(
    client: &mut Client,
    now: i64,
    duration: Duration,
    allow_vmem: bool,
    allow_hygiene: bool,
    allow_distill: bool,
    allow_skill_miner: bool,
) -> Result<Option<JobLease>> {
    let seconds = i64::try_from(duration.as_secs())?;
    if seconds == 0 || duration.subsec_nanos() != 0 {
        return Err(invalid(
            "job lease must be a positive number of whole seconds",
        ));
    }
    let expires = now
        .checked_add(seconds)
        .ok_or_else(|| invalid("job lease expiration overflows"))?;
    let mut tx = client.transaction()?;
    tx.execute(
        "WITH expired AS (
            SELECT id FROM jobs WHERE state='leased' AND leased_until<=$1 FOR UPDATE SKIP LOCKED
         )
         UPDATE jobs j SET state=CASE WHEN attempts>=max_attempts THEN 'dead_letter' ELSE 'queued' END,
           available_at=leased_until,leased_until=NULL,error_class='lease_expired'
         FROM expired e WHERE j.id=e.id", &[&now],
    )?;
    let row = tx.query_opt(
        "WITH next AS (
            SELECT id FROM jobs WHERE state IN ('queued','failed') AND available_at<=$1
            AND ($3 OR kind<>'vmem_enrich') AND ($4 OR kind<>'amem_hygiene')
            AND ($5 OR kind<>'distill_session') AND ($6 OR kind<>'skill_miner')
            ORDER BY CASE WHEN kind='embed_batch' THEN 0
                          WHEN kind='vmem_enrich' AND attempts>0 THEN 2 ELSE 1 END,available_at,id
            LIMIT 1 FOR UPDATE SKIP LOCKED
         )
         UPDATE jobs j SET state='leased',attempts=attempts+1,leased_until=$2
         FROM next WHERE j.id=next.id RETURNING j.id,j.kind,j.attempts",
        &[
            &now,
            &expires,
            &allow_vmem,
            &allow_hygiene,
            &allow_distill,
            &allow_skill_miner,
        ],
    )?;
    tx.commit()?;
    row.map(|r| {
        Ok(JobLease {
            id: r.get(0),
            kind: r.get(1),
            attempt: u32::try_from(r.get::<_, i64>(2))?,
        })
    })
    .transpose()
}

pub(super) fn complete(client: &mut Client, lease: &JobLease, now: i64) -> Result<bool> {
    Ok(client.execute(
        "UPDATE jobs SET state='completed',leased_until=NULL,error_class=NULL
         WHERE id=$1 AND attempts=$2 AND state='leased' AND leased_until>$3",
        &[&lease.id, &i64::from(lease.attempt), &now],
    )? == 1)
}

pub(super) fn normalize(client: &mut Client) -> Result<u64> {
    let ceiling = i64::from(crate::MAX_TOTAL_ATTEMPTS);
    let mut tx = client.transaction()?;
    // Same fence as `PostgresStorageBackend::write`, so job locks are taken in one order.
    tx.query_one("SELECT singleton FROM index_writer FOR UPDATE", &[])?;
    let changed = tx.execute(
        "WITH stale AS (
            SELECT id FROM jobs WHERE kind IN ('vmem_enrich','amem_hygiene','distill_session','skill_miner')
              AND ((max_attempts>$1 AND attempts<$1)
                OR (max_attempts>attempts AND attempts>=$1)
                OR (state IN ('queued','failed') AND attempts>=$1)
                OR (state='dead_letter' AND error_class IS NULL))
            ORDER BY id FOR UPDATE
         )
         UPDATE jobs j SET max_attempts=GREATEST(j.attempts,LEAST(j.max_attempts,$1)),
           error_class=CASE WHEN j.state<>'leased' AND j.error_class IS NULL
                AND (j.state='dead_letter' OR j.attempts>=$1) THEN 'transient' ELSE j.error_class END,
           state=CASE WHEN j.state IN ('queued','failed') AND j.attempts>=$1
              THEN 'dead_letter' ELSE j.state END
         FROM stale s WHERE j.id=s.id",
        &[&ceiling],
    )?;
    tx.commit()?;
    Ok(changed)
}

pub(super) fn extend(
    client: &mut Client,
    lease: &JobLease,
    now: i64,
    duration: Duration,
) -> Result<bool> {
    let until = crate::lease_deadline(now, duration)?;
    Ok(client.execute(
        "UPDATE jobs SET leased_until=GREATEST(leased_until,$4)
         WHERE id=$1 AND attempts=$2 AND state='leased' AND leased_until>$3",
        &[&lease.id, &i64::from(lease.attempt), &now, &until],
    )? == 1)
}

pub(super) fn fail(
    client: &mut Client,
    lease: &JobLease,
    now: i64,
    error: JobErrorClass,
) -> Result<bool> {
    let retry = now.saturating_add(1_i64 << lease.attempt.min(8));
    Ok(client.execute(
        "UPDATE jobs SET state=CASE WHEN $6 OR attempts>=max_attempts THEN 'dead_letter' ELSE 'failed' END,
         leased_until=NULL,error_class=$4,available_at=$5
         WHERE id=$1 AND attempts=$2 AND state='leased' AND leased_until>$3",
        &[&lease.id,&i64::from(lease.attempt),&now,&error.as_str(),&retry,&error.is_terminal()],
    )? == 1)
}

pub(super) fn dead(client: &mut Client, limit: u32) -> Result<Vec<DeadLetter>> {
    client.query("SELECT id,kind,attempts,error_class,attempts>=max_attempts FROM jobs WHERE state='dead_letter' ORDER BY id LIMIT $1",
        &[&i64::from(limit)])?.into_iter().map(|row| {
        let error = JobErrorClass::from_storage(row.get::<_, &str>(3))
            .ok_or(IndexError::Corrupt("unknown job error class"))?;
        Ok(DeadLetter {id:row.get(0),kind:row.get(1),attempts:u32::try_from(row.get::<_,i64>(2))?,error,exhausted:row.get(4)})
    }).collect()
}

pub(super) fn dead_classes(client: &mut Client) -> Result<Vec<(JobErrorClass, bool, u64)>> {
    client
        .query(
            "SELECT error_class, attempts>=max_attempts, count(*) FROM jobs WHERE state='dead_letter'
             GROUP BY 1, 2 ORDER BY 1, 2",
            &[],
        )?
        .into_iter()
        .map(|row| {
            let class = JobErrorClass::from_storage(row.get::<_, &str>(0))
                .ok_or(IndexError::Corrupt("unknown job error class"))?;
            Ok((class, row.get(1), u64::try_from(row.get::<_, i64>(2))?))
        })
        .collect()
}

pub(super) fn retry(client: &mut Client, id: i64, now: i64) -> Result<crate::JobRetry> {
    let ceiling = i64::from(crate::MAX_TOTAL_ATTEMPTS);
    let changed = client.execute(
        "UPDATE jobs SET state='queued', available_at=$2,
            max_attempts=CASE WHEN kind IN ('vmem_enrich','amem_hygiene','distill_session','skill_miner')
                THEN LEAST(attempts+$3,$4) ELSE attempts+$3 END,
            error_class=NULL
         WHERE id=$1 AND state='dead_letter'
           AND (kind NOT IN ('vmem_enrich','amem_hygiene','distill_session','skill_miner') OR attempts<$4)",
        &[&id, &now, &i64::from(crate::RETRY_ATTEMPTS), &ceiling],
    )?;
    if changed == 1 {
        return Ok(crate::JobRetry::Requeued);
    }
    let dead: bool = client
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1 AND state='dead_letter')",
            &[&id],
        )?
        .get(0);
    Ok(if dead {
        crate::JobRetry::CeilingReached
    } else {
        crate::JobRetry::NotDeadLetter
    })
}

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
    // Budgets granted under an older policy never exceed the enrichment ceiling. Rows another
    // transaction holds are skipped, in id order, so concurrent workers cannot deadlock.
    let ceiling = i64::from(crate::MAX_TOTAL_ATTEMPTS);
    tx.execute(
        "WITH stale AS (
            SELECT id FROM jobs WHERE kind IN ('vmem_enrich','amem_hygiene') AND ((max_attempts>$1 AND attempts<$1)
              OR (state IN ('queued','failed') AND attempts>=$1)
              OR (state='dead_letter' AND error_class IS NULL))
            ORDER BY id FOR UPDATE SKIP LOCKED
         )
         UPDATE jobs j SET max_attempts=GREATEST(j.attempts,LEAST(j.max_attempts,$1)),
           error_class=CASE WHEN j.state<>'leased' AND j.error_class IS NULL
                AND (j.state='dead_letter' OR j.attempts>=$1)
              THEN 'transient' ELSE j.error_class END,
           state=CASE WHEN j.state IN ('queued','failed') AND j.attempts>=$1
              THEN 'dead_letter' ELSE j.state END
         FROM stale s WHERE j.id=s.id",
        &[&ceiling],
    )?;
    let row = tx.query_opt(
        "WITH next AS (
            SELECT id FROM jobs WHERE state IN ('queued','failed') AND available_at<=$1
            AND ($3 OR kind<>'vmem_enrich') AND ($4 OR kind<>'amem_hygiene')
            AND NOT (kind IN ('vmem_enrich','amem_hygiene') AND attempts>=$5)
            ORDER BY CASE WHEN kind='embed_batch' THEN 0
                          WHEN kind='vmem_enrich' AND attempts>0 THEN 2 ELSE 1 END,available_at,id
            LIMIT 1 FOR UPDATE SKIP LOCKED
         )
         UPDATE jobs j SET state='leased',attempts=attempts+1,leased_until=$2,
           max_attempts=CASE WHEN kind IN ('vmem_enrich','amem_hygiene')
             THEN GREATEST(attempts+1,LEAST(max_attempts,$5)) ELSE max_attempts END
         FROM next WHERE j.id=next.id RETURNING j.id,j.kind,j.attempts",
        &[&now, &expires, &allow_vmem, &allow_hygiene, &ceiling],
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

pub(super) fn extend(
    client: &mut Client,
    lease: &JobLease,
    now: i64,
    duration: Duration,
) -> Result<bool> {
    let until = now.saturating_add(i64::try_from(duration.as_secs())?);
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
    client.query("SELECT id,kind,attempts,error_class FROM jobs WHERE state='dead_letter' ORDER BY id LIMIT $1",
        &[&i64::from(limit)])?.into_iter().map(|row| {
        let error = match row.get::<_, &str>(3) {
            "unsupported_kind" => JobErrorClass::UnsupportedKind,
            "lease_expired" => JobErrorClass::LeaseExpired,
            "transient" => JobErrorClass::Transient,
            "embedding_config" => JobErrorClass::EmbeddingConfig,
            "embedding_client" => JobErrorClass::EmbeddingClient,
            "embedding_response" => JobErrorClass::EmbeddingResponse,
            "embedding_transient" => JobErrorClass::EmbeddingTransient,
            "provider_model_mismatch" => JobErrorClass::ProviderModelMismatch,
            "enrichment_input" => JobErrorClass::EnrichmentInput,
            "enrichment_response" => JobErrorClass::EnrichmentResponse,
            "enrichment_config" => JobErrorClass::EnrichmentConfig,
            "enrichment_auth" => JobErrorClass::EnrichmentAuth,
            _ => return Err(IndexError::Corrupt("unknown job error class").into()),
        };
        Ok(DeadLetter {id:row.get(0),kind:row.get(1),attempts:u32::try_from(row.get::<_,i64>(2))?,error})
    }).collect()
}

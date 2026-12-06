use super::*;

const UNCOVERED: &str =
    "FROM items i
     LEFT JOIN outcomes o ON o.namespace_id=$1 AND o.item_id=i.id AND o.content_sha256=i.content_sha256
     LEFT JOIN vectors v ON v.namespace_id=$1 AND v.item_id=i.id AND v.content_sha256=i.content_sha256
     WHERE CASE WHEN $2 OR i.privacy_tier='standard'
         THEN CASE WHEN o.status IN ('failed_empty_input','failed_input_rejected','failed_invalid_vector')
              THEN false ELSE o.status IS DISTINCT FROM 'written' OR v.item_id IS NULL END
         ELSE o.status IS DISTINCT FROM 'skipped_off_prem'
     END";

pub(super) fn stage(tx: &mut Transaction<'_>, stage: &EmbeddingStage, now: i64) -> Result<i64> {
    let dimensions = stage.dimensions.ok_or_else(|| invalid(
        "PostgreSQL requires dimensions when staging a namespace. Rebuild with a configured embedding provider."
    ))?;
    if dimensions == 0 {
        return Err(invalid(
            "embedding dimensions must be positive. Set dimensions to the provider output size in embeddingProviders.",
        ));
    }
    if dimensions > 16000 {
        return Err(StorageError::PostgresDimensions.into());
    }
    let dimensions = i32::try_from(dimensions)?;
    if tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM active_namespace WHERE namespace_id=$1)",
            &[&stage.namespace_id],
        )?
        .get(0)
    {
        return Err(EmbeddingStageError::ActiveNamespace.into());
    }
    let job_id: i64=tx.query_one(
        "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
         VALUES ($1,'embed_batch','queued',$2,3)
         ON CONFLICT(dedupe_key) DO UPDATE SET
           max_attempts=CASE WHEN jobs.state IN ('completed','dead_letter') THEN jobs.attempts+3 ELSE jobs.max_attempts END,
           available_at=CASE WHEN jobs.state IN ('completed','dead_letter') THEN excluded.available_at ELSE jobs.available_at END,
           error_class=CASE WHEN jobs.state IN ('completed','dead_letter') THEN NULL ELSE jobs.error_class END,
           state=CASE WHEN jobs.state IN ('completed','dead_letter') THEN 'queued' ELSE jobs.state END
         RETURNING id",&[&format!("embed_batch:{}",stage.namespace_id),&now],
    )?.get(0);
    if tx.execute(
        "INSERT INTO stages(namespace_id,provider,on_prem,job_id,dimensions) VALUES ($1,$2,$3,$4,$5)
         ON CONFLICT(namespace_id) DO UPDATE SET job_id=excluded.job_id
         WHERE stages.provider=excluded.provider AND stages.on_prem=excluded.on_prem
             AND stages.dimensions=excluded.dimensions",
        &[
            &stage.namespace_id,
            &stage.provider,
            &stage.on_prem,
            &job_id,
            &dimensions,
        ],
    )? == 0
    {
        return Err(EmbeddingStageError::ProviderConflict.into());
    }
    tx.execute(
        "DELETE FROM outcomes WHERE namespace_id=$1 AND status LIKE 'failed_%'",
        &[&stage.namespace_id],
    )?;
    tx.execute(
        &format!("INSERT INTO pending SELECT $1,i.id {UNCOVERED} ON CONFLICT DO NOTHING"),
        &[&stage.namespace_id, &stage.on_prem],
    )?;
    Ok(job_id)
}

fn stage_row(r: ::postgres::Row) -> EmbeddingStage {
    EmbeddingStage {
        namespace_id: r.get(0),
        provider: r.get(1),
        on_prem: r.get(2),
        upstream_model: r.get(3),
        dimensions: Some(r.get::<_, i32>(4) as usize),
    }
}

pub(super) fn load(db: &mut Client, job_id: i64) -> Result<Option<EmbeddingStage>> {
    Ok(db
        .query_opt(
            "SELECT namespace_id,provider,on_prem,upstream_model,dimensions FROM stages WHERE job_id=$1",
            &[&job_id],
        )?
        .map(stage_row))
}

pub(super) fn active_stage(db: &mut Client) -> Result<Option<EmbeddingStage>> {
    Ok(db
        .query_opt(
            "SELECT s.namespace_id,s.provider,s.on_prem,s.upstream_model,s.dimensions
         FROM stages s JOIN active_namespace a USING(namespace_id)",
            &[],
        )?
        .map(stage_row))
}

pub(super) fn candidates(
    db: &mut Client,
    stage: &EmbeddingStage,
    limit: u32,
) -> Result<Vec<EmbeddingCandidate>> {
    db.query(
        "SELECT i.kind,i.scope_id,i.item_id,i.content_sha256,i.privacy_tier,
            CASE WHEN $2 OR i.privacy_tier='standard' THEN i.body ELSE ''::bytea END
         FROM pending p JOIN items i ON i.id=p.item_id WHERE p.namespace_id=$1
         ORDER BY i.kind,i.id LIMIT $3",
        &[&stage.namespace_id, &stage.on_prem, &i64::from(limit)],
    )?
    .into_iter()
    .map(|r| {
        Ok(EmbeddingCandidate {
            key: ItemKey {
                scope: scope(r.get(0))?,
                scope_id: r.get(1),
                item_id: r.get(2),
            },
            content_sha256: r.get(3),
            privacy_tier: privacy(r.get(4))?,
            body: String::from_utf8(r.get(5))?,
        })
    })
    .collect()
}

pub(super) fn finish(
    tx: &mut Transaction<'_>,
    lease: &JobLease,
    ns: &EmbeddingNamespace<'_>,
    results: &[EmbeddingResult<'_>],
    now: i64,
) -> Result<crate::JobFinish> {
    let Some(row)=tx.query_opt(
        "SELECT s.namespace_id,s.on_prem,s.upstream_model,s.dimensions FROM stages s JOIN jobs j ON j.id=s.job_id
         WHERE j.id=$1 AND j.attempts=$2 AND j.state='leased' AND j.leased_until>$3 FOR UPDATE OF j",
        &[&lease.id,&i64::from(lease.attempt),&now],
    )? else {return Ok(crate::JobFinish::LeaseLost);};
    let id: String = row.get(0);
    let on_prem: bool = row.get(1);
    let mut upstream: Option<String> = row.get(2);
    if id != ns.id() || row.get::<_, i32>(3) != search::dimensions(ns)? {
        return Err(invalid("embedding provider namespace changed"));
    }
    for result in results {
        let item = result.item;
        let eligible = on_prem || item.privacy_tier == PrivacyTier::Standard;
        let (status, model) = match (&result.outcome, eligible) {
            (EmbeddingOutcome::Written { upstream_model, .. }, true) => {
                ("written", Some(*upstream_model))
            }
            (EmbeddingOutcome::SkippedOffPrem, false) => ("skipped_off_prem", None),
            (
                EmbeddingOutcome::Failed {
                    reason,
                    upstream_model,
                },
                true,
            ) => (
                match reason {
                    EmbeddingItemFailure::EmptyInput => "failed_empty_input",
                    EmbeddingItemFailure::InputRejected => "failed_input_rejected",
                    EmbeddingItemFailure::InvalidVector => "failed_invalid_vector",
                },
                *upstream_model,
            ),
            _ => {
                return Err(invalid(
                    "embedding outcome disagrees with privacy eligibility",
                ));
            }
        };
        let Some(current) = tx.query_opt(
            "SELECT id FROM items WHERE kind=$1 AND scope_id=$2 AND item_id=$3
             AND content_sha256=$4 AND privacy_tier=$5",
            &[
                &kind(item.key.scope),
                &item.key.scope_id,
                &item.key.item_id,
                &item.content_sha256,
                &tier(item.privacy_tier),
            ],
        )?
        else {
            continue;
        };
        let source: i64 = current.get(0);
        if let Some(model) = model
            && upstream.get_or_insert_with(|| model.into()) != model
        {
            return Err(EmbeddingStageError::UpstreamModelChanged.into());
        }
        tx.execute(
            "DELETE FROM pending WHERE namespace_id=$1 AND item_id=$2",
            &[&id, &source],
        )?;
        tx.execute(
            "INSERT INTO outcomes VALUES ($1,$2,$3,$4) ON CONFLICT(namespace_id,item_id) DO UPDATE SET
             content_sha256=excluded.content_sha256,status=excluded.status",
            &[&id,&source,&item.content_sha256,&status],
        )?;
        if let EmbeddingOutcome::Written {
            values,
            upstream_model,
        } = result.outcome
        {
            search::put(
                tx,
                ns,
                &[ItemVector {
                    key: &item.key,
                    expected_sha256: &item.content_sha256,
                    values,
                }],
            )?;
            if item.key.scope == ItemScope::Vmem {
                tx.execute(
                    "INSERT INTO deltas(namespace_id,item_id,content_sha256,created_at,upstream_model)
                     VALUES ($1,$2,$3,$4,$5)
                     ON CONFLICT(namespace_id,item_id) DO UPDATE SET sequence=DEFAULT,
                       content_sha256=excluded.content_sha256,created_at=excluded.created_at,upstream_model=excluded.upstream_model",
                    &[&id,&source,&item.content_sha256,&now,&upstream_model],
                )?;
            }
        } else {
            tx.execute(
                "DELETE FROM vectors WHERE namespace_id=$1 AND item_id=$2",
                &[&id, &source],
            )?;
            tx.execute(
                "DELETE FROM deltas WHERE namespace_id=$1 AND item_id=$2",
                &[&id, &source],
            )?;
        }
    }
    tx.execute(
        "UPDATE stages SET upstream_model=$2 WHERE namespace_id=$1",
        &[&id, &upstream],
    )?;
    let state: String = tx
        .query_one(
            "UPDATE jobs SET state=CASE WHEN EXISTS(SELECT 1 FROM pending WHERE namespace_id=$3)
            THEN 'queued' ELSE 'completed' END,available_at=$2,leased_until=NULL,error_class=NULL,
            max_attempts=attempts+3 WHERE id=$1 RETURNING state",
            &[&lease.id, &now, &id],
        )?
        .get(0);
    Ok(if state == "queued" {
        crate::JobFinish::Requeued
    } else {
        crate::JobFinish::Completed
    })
}

pub(super) fn progress(
    db: &mut impl ::postgres::GenericClient,
    id: &str,
) -> Result<EmbeddingProgress> {
    let r=db.query_one(
        "SELECT count(*) FILTER (WHERE (s.on_prem OR i.privacy_tier='standard') AND o.status='written' AND v.item_id IS NOT NULL),
                count(*) FILTER (WHERE (s.on_prem OR i.privacy_tier='standard') AND o.status LIKE 'failed_%'),
                count(*) FILTER (WHERE NOT s.on_prem AND i.privacy_tier<>'standard' AND o.status='skipped_off_prem'),
                (SELECT upstream_model FROM stages WHERE namespace_id=$1)
         FROM outcomes o JOIN stages s ON s.namespace_id=o.namespace_id
         JOIN items i ON i.id=o.item_id AND i.content_sha256=o.content_sha256
         LEFT JOIN vectors v ON v.namespace_id=o.namespace_id AND v.item_id=o.item_id AND v.content_sha256=o.content_sha256
         WHERE o.namespace_id=$1",&[&id],
    )?;
    Ok(EmbeddingProgress {
        written: u64::try_from(r.get::<_, i64>(0))?,
        failed: u64::try_from(r.get::<_, i64>(1))?,
        skipped: u64::try_from(r.get::<_, i64>(2))?,
        upstream_model: r.get(3),
    })
}

pub(super) fn switch(tx: &mut Transaction<'_>, id: &str) -> Result<EmbeddingProgress> {
    let progress = progress(tx, id)?;
    let job=tx.query_opt("SELECT s.on_prem,j.state,j.error_class FROM stages s JOIN jobs j ON j.id=s.job_id WHERE s.namespace_id=$1 FOR UPDATE OF j",&[&id])?;
    let rebuild = "Run asrv index rebuild --provider NAME, then try the switch again.";
    let repair = "Check the provider configuration and output, then rebuild the namespace.";
    let refusal = match job {
        None => Some(("embedding namespace has no queued rebuild".into(), rebuild)),
        Some(row) => {
            let on_prem: bool = row.get(0);
            let state: &str = row.get(1);
            let class: Option<&str> = row.get(2);
            if state == "dead_letter" {
                Some((
                    format!(
                        "embedding rebuild failed with error class {}",
                        class.unwrap_or("unknown")
                    ),
                    repair,
                ))
            } else if state != "completed" {
                Some((
                    "embedding namespace has no completed rebuild".into(),
                    "Wait for the rebuild to complete, then try the switch again.",
                ))
            } else if tx
                .query_one(
                    &format!("SELECT EXISTS(SELECT 1 {UNCOVERED})"),
                    &[&id, &on_prem],
                )?
                .get(0)
            {
                Some(("embedding namespace coverage is incomplete".into(), rebuild))
            } else if progress.written == 0 {
                Some((
                    "embedding namespace has no current written vectors".into(),
                    repair,
                ))
            } else {
                None
            }
        }
    };
    if let Some((reason, next)) = refusal {
        return Err(EmbeddingSwitchError {
            reason,
            next,
            progress,
        }
        .into());
    }
    tx.execute("INSERT INTO active_namespace VALUES (true,$1) ON CONFLICT(singleton) DO UPDATE SET namespace_id=excluded.namespace_id",&[&id])?;
    Ok(progress)
}

pub(super) fn coverage(db: &mut Client) -> Result<Vec<crate::NamespaceCoverage>> {
    let stages = db.query(
        "SELECT s.namespace_id, s.provider, s.on_prem, j.state,
                EXISTS(SELECT 1 FROM active_namespace a WHERE a.namespace_id=s.namespace_id)
         FROM stages s JOIN jobs j ON j.id=s.job_id ORDER BY s.namespace_id",
        &[],
    )?;
    stages
        .into_iter()
        .map(|row| {
            let namespace_id: String = row.get(0);
            let on_prem: bool = row.get(2);
            let remaining: i64 = db
                .query_one(
                    &format!("SELECT count(*) {UNCOVERED}"),
                    &[&namespace_id, &on_prem],
                )?
                .get(0);
            Ok(crate::NamespaceCoverage {
                progress: progress(db, &namespace_id)?,
                remaining: u64::try_from(remaining)?,
                provider: row.get(1),
                on_prem,
                active: row.get(4),
                job_state: row.get(3),
                namespace_id,
            })
        })
        .collect()
}

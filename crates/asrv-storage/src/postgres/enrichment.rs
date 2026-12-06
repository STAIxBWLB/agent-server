use ::postgres::GenericClient;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::*;

const COOLDOWN: i64 = 300;
const ATTEMPTS: i64 = 3;
const MAX_ATTEMPTS: i64 = crate::MAX_TOTAL_ATTEMPTS as i64;
const HYGIENE_NEIGHBOURS: i64 = 8;

fn backlog(tx: &mut Transaction<'_>, kind: &str) -> Result<bool> {
    Ok(tx.query_one("SELECT EXISTS(SELECT 1 FROM jobs WHERE kind=$1 AND state IN ('queued','leased','failed'))",
        &[&kind])?.get(0))
}

pub(super) fn queue_vmem(
    tx: &mut Transaction<'_>,
    recipe: &VmemEnrichmentRecipe<'_>,
    now: i64,
) -> Result<()> {
    if backlog(tx, VMEM_ENRICH)? {
        return Ok(());
    }
    let ready = now.saturating_sub(COOLDOWN);
    let rows = tx.query(
        "SELECT i.id,i.scope_id,i.item_id,i.content_sha256,i.privacy_tier,e.job_id
         FROM items i LEFT JOIN vmem_enrichment_jobs e
           ON e.recipe=$1 AND e.item_id=i.id AND e.sha=i.content_sha256 AND e.tier=i.privacy_tier
         LEFT JOIN jobs j ON j.id=e.job_id WHERE i.kind='vmem'
         AND (e.job_id IS NULL OR (j.state='dead_letter' AND j.available_at<=$2 AND j.attempts<$3
                 AND j.error_class IN ('transient','lease_expired','enrichment_auth')))
         ORDER BY (e.job_id IS NOT NULL),i.id LIMIT 32",
        &[&recipe.fingerprint, &ready, &MAX_ATTEMPTS],
    )?;
    for row in rows {
        if let Some(job) = row.get::<_, Option<i64>>(5) {
            tx.execute("UPDATE jobs SET state='queued',available_at=$2,max_attempts=LEAST(attempts+$3,$4),error_class=NULL
                        WHERE id=$1 AND state='dead_letter'",&[&job,&now,&ATTEMPTS,&MAX_ATTEMPTS])?;
            continue;
        }
        let item: i64 = row.get(0);
        let vault: &str = row.get(1);
        let stem: &str = row.get(2);
        let hash: &str = row.get(3);
        let tier: &str = row.get(4);
        let key =
            serde_json::to_string(&(VMEM_ENRICH, recipe.fingerprint, vault, stem, hash, tier))?;
        let job: i64 = tx
            .query_one(
                "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
             VALUES ($1,$2,'queued',$3,$4) RETURNING id",
                &[&key, &VMEM_ENRICH, &now, &ATTEMPTS],
            )?
            .get(0);
        tx.execute(
            "INSERT INTO vmem_enrichment_jobs VALUES ($1,$2,$3,$4,$5)",
            &[&job, &recipe.fingerprint, &item, &hash, &tier],
        )?;
    }
    Ok(())
}

pub(super) fn vmem_input(
    db: &mut impl GenericClient,
    lease: &JobLease,
    now: i64,
) -> Result<Option<VmemEnrichmentInput>> {
    db.query_opt(
        "SELECT e.recipe,i.scope_id,i.item_id,i.content_sha256,i.body,i.privacy_tier
         FROM vmem_enrichment_jobs e JOIN jobs j ON j.id=e.job_id JOIN items i ON i.id=e.item_id
           AND i.kind='vmem' AND i.content_sha256=e.sha AND i.privacy_tier=e.tier
         WHERE j.id=$1 AND j.attempts=$2 AND j.state='leased' AND j.leased_until>$3",
        &[&lease.id, &i64::from(lease.attempt), &now],
    )?
    .map(|row| {
        Ok(VmemEnrichmentInput {
            recipe: row.get(0),
            vault: row.get(1),
            stem: row.get(2),
            sha256: row.get(3),
            body: String::from_utf8(row.get(4))?,
            privacy_tier: privacy(row.get(5))?,
        })
    })
    .transpose()
}

fn lock_lease(tx: &mut Transaction<'_>, lease: &JobLease, now: i64, kind: &str) -> Result<bool> {
    Ok(tx.query_opt(
        "SELECT id FROM jobs WHERE id=$1 AND attempts=$2 AND state='leased' AND leased_until>$3 AND kind=$4 FOR UPDATE",
        &[&lease.id,&i64::from(lease.attempt),&now,&kind],
    )?.is_some())
}

fn complete(tx: &mut Transaction<'_>, lease: &JobLease) -> Result<crate::JobFinish> {
    tx.execute(
        "UPDATE jobs SET state='completed',leased_until=NULL,error_class=NULL WHERE id=$1",
        &[&lease.id],
    )?;
    Ok(crate::JobFinish::Completed)
}

pub(super) fn finish_vmem(
    tx: &mut Transaction<'_>,
    lease: &JobLease,
    drafts: &[NewProposal],
    now: i64,
) -> Result<crate::JobFinish> {
    if !lock_lease(tx, lease, now, VMEM_ENRICH)? {
        return Ok(crate::JobFinish::LeaseLost);
    }
    if let Some(input) = vmem_input(tx, lease, now)? {
        for draft in drafts {
            if draft.target != ProposalTarget::Vmem
                || draft.scope != input.vault
                || draft.expected_sha.as_deref() != Some(input.sha256.as_str())
                || !draft
                    .source_refs
                    .iter()
                    .any(|source| source.id == input.stem && source.sha256 == input.sha256)
            {
                return Err(ProposalError::Invalid.into());
            }
            if proposals::current_sources(tx, draft)? {
                proposals::insert(tx, draft)?;
            }
        }
    }
    complete(tx, lease)
}

struct Member {
    row_id: i64,
    entry: String,
    sha: String,
    tier: String,
    at: Option<String>,
}

impl Member {
    fn read(row: &::postgres::Row, offset: usize) -> Self {
        Self {
            row_id: row.get(offset),
            entry: row.get(offset + 1),
            sha: row.get(offset + 2),
            tier: row.get(offset + 3),
            at: row.get(offset + 4),
        }
    }

    fn has_time(&self) -> bool {
        self.at
            .as_deref()
            .is_some_and(|at| OffsetDateTime::parse(at, &Rfc3339).is_ok())
    }

    fn binding(&self) -> (&str, &str, &str) {
        (&self.entry, &self.sha, &self.tier)
    }
}

pub(super) fn scan(
    tx: &mut Transaction<'_>,
    recipe: &str,
    after: i64,
    now: i64,
) -> Result<HygieneScan> {
    if backlog(tx, AMEM_HYGIENE)? {
        return Ok(HygieneScan {
            next_after: after,
            skipped_missing_time: 0,
        });
    }
    let Some(row)=tx.query_opt(
        "SELECT i.id,i.item_id,i.content_sha256,i.privacy_tier,i.authored_at,i.scope_id,a.namespace_id,v.embedding::real[]
         FROM active_namespace a JOIN vectors v ON v.namespace_id=a.namespace_id
         JOIN items i ON i.id=v.item_id AND i.content_sha256=v.content_sha256
         WHERE i.kind='amem' AND i.id>$1 ORDER BY i.id LIMIT 1",
        &[&after],
    )? else {return Ok(HygieneScan::default());};
    let anchor = Member::read(&row, 0);
    let project: &str = row.get(5);
    let namespace: &str = row.get(6);
    let vector: Vec<f32> = row.get(7);
    let neighbours = tx.query(
        "SELECT i.id,i.item_id,i.content_sha256,i.privacy_tier,i.authored_at
         FROM items i JOIN vectors v ON i.id=v.item_id AND i.content_sha256=v.content_sha256
         WHERE i.kind='amem' AND i.scope_id=$1 AND v.namespace_id=$2 AND i.id<>$3
         AND -(v.embedding <#> $4::real[]::vector)>=0.90
         ORDER BY v.embedding <#> $4::real[]::vector,i.item_id COLLATE \"C\" LIMIT $5",
        &[
            &project,
            &namespace,
            &anchor.row_id,
            &vector,
            &HYGIENE_NEIGHBOURS,
        ],
    )?;
    let mut scan = HygieneScan {
        next_after: anchor.row_id,
        skipped_missing_time: 0,
    };
    for row in neighbours {
        let other = Member::read(&row, 0);
        if !anchor.has_time() || !other.has_time() {
            scan.skipped_missing_time += 1;
            continue;
        }
        let (a, b) = if anchor.entry < other.entry {
            (&anchor, &other)
        } else {
            (&other, &anchor)
        };
        let key = serde_json::to_string(&(
            AMEM_HYGIENE,
            recipe,
            namespace,
            project,
            a.binding(),
            b.binding(),
        ))?;
        let Some(job)=tx.query_opt(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts) VALUES ($1,$2,'queued',$3,$4)
             ON CONFLICT(dedupe_key) DO UPDATE SET state='queued',available_at=excluded.available_at,
                 max_attempts=LEAST(jobs.attempts+excluded.max_attempts,$6),error_class=NULL
             WHERE jobs.state='dead_letter' AND jobs.available_at<=$5 AND jobs.attempts<$6
                   AND jobs.error_class IN ('transient','lease_expired','enrichment_auth') RETURNING id",
            &[&key,&AMEM_HYGIENE,&now,&ATTEMPTS,&now.saturating_sub(COOLDOWN),&MAX_ATTEMPTS],
        )? else {continue;};
        tx.execute("INSERT INTO amem_hygiene_jobs VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(job_id) DO NOTHING",
            &[&job.get::<_,i64>(0),&recipe,&namespace,&project,&a.row_id,&b.row_id,&a.sha,&b.sha,&a.tier,&b.tier])?;
        return Ok(HygieneScan {
            next_after: after,
            skipped_missing_time: 0,
        });
    }
    Ok(scan)
}

pub(super) fn hygiene_input(
    db: &mut impl GenericClient,
    lease: &JobLease,
    now: i64,
) -> Result<Option<HygienePair>> {
    db.query_opt(
        "SELECT h.recipe,h.project_id,a.item_id,a.content_sha256,a.authored_at,a.privacy_tier,a.body,
                b.item_id,b.content_sha256,b.authored_at,b.privacy_tier,b.body
         FROM amem_hygiene_jobs h JOIN jobs j ON j.id=h.job_id
         JOIN active_namespace active ON active.namespace_id=h.namespace_id
         JOIN items a ON a.id=h.left_item AND a.scope_id=h.project_id AND a.content_sha256=h.left_sha AND a.privacy_tier=h.left_tier
         JOIN items b ON b.id=h.right_item AND b.scope_id=h.project_id AND b.content_sha256=h.right_sha AND b.privacy_tier=h.right_tier
         WHERE j.id=$1 AND j.attempts=$2 AND j.state='leased' AND j.leased_until>$3
           AND a.authored_at IS NOT NULL AND b.authored_at IS NOT NULL",
        &[&lease.id,&i64::from(lease.attempt),&now],
    )?.map(|r| {
        let entry = |i: usize| -> Result<HygieneEntry> {
            Ok(HygieneEntry {id:r.get(i),sha:r.get(i+1),authored_at:r.get(i+2),tier:privacy(r.get(i+3))?,
                body:String::from_utf8(r.get(i+4))?})
        };
        Ok(HygienePair {recipe:r.get(0),project:r.get(1),entries:[entry(2)?,entry(7)?]})
    }).transpose()
}

pub(super) fn finish_hygiene(
    tx: &mut Transaction<'_>,
    lease: &JobLease,
    drafts: &[NewProposal],
    now: i64,
) -> Result<crate::JobFinish> {
    if !lock_lease(tx, lease, now, AMEM_HYGIENE)? {
        return Ok(crate::JobFinish::LeaseLost);
    }
    if let Some(pair) = hygiene_input(tx, lease, now)? {
        for draft in drafts {
            if draft.target != ProposalTarget::Amem
                || draft.scope != pair.project
                || draft.source_refs.len() != 2
                || !pair.entries.iter().all(|entry| {
                    draft
                        .source_refs
                        .iter()
                        .any(|source| source.id == entry.id && source.sha256 == entry.sha)
                })
            {
                return Err(ProposalError::Invalid.into());
            }
            proposals::insert(tx, draft)?;
        }
    }
    complete(tx, lease)
}

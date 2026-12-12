use std::{collections::BTreeSet, io};

use ::postgres::GenericClient;

use crate::{
    NewSkillCandidate, NewSkillCandidateJob, SKILL_MINER, SkillCandidate, SkillCandidateJob,
    SkillCandidateKind, SkillCandidateProducer, SkillCandidateSource, SkillCandidateSourceKind,
    SkillCandidateStatus,
    skill_candidates::{
        candidate_id, parse_privacy_tier, privacy_tier_name, supports_rule, valid_sha256,
    },
};

use super::*;

fn invalid() -> io::Error {
    io::Error::other("invalid skill candidate record")
}

pub(super) fn purge_amem_sources(
    tx: &mut impl GenericClient,
    project: &str,
    item: Option<&str>,
) -> Result<()> {
    tx.execute(
        "DELETE FROM skill_candidates AS candidate
         WHERE EXISTS (
             SELECT 1 FROM jsonb_array_elements(candidate.sources::jsonb) AS source
             WHERE source->>'kind'='amem'
               AND source->>'project'=$1
               AND ($2::text IS NULL OR source->>'reference'='mem:' || $2)
         )",
        &[&project, &item],
    )?;
    Ok(())
}

fn job_input(
    db: &mut impl GenericClient,
    lease: &JobLease,
    now: i64,
) -> Result<Option<SkillCandidateJob>> {
    db.query_opt(
        "SELECT h.group_scopes,h.group_sha256,h.seed_ref,h.cluster_sha256,h.recipe,
                EXISTS(SELECT 1 FROM skill_candidates c WHERE c.group_sha256=h.group_sha256
                    AND c.seed_ref=h.seed_ref AND c.recipe=h.recipe)
         FROM jobs j JOIN skill_candidate_jobs h ON h.job_id=j.id
         WHERE j.id=$1 AND j.kind=$2 AND j.attempts=$3 AND j.state='leased' AND j.leased_until>$4",
        &[&lease.id, &SKILL_MINER, &i64::from(lease.attempt), &now],
    )?
    .map(|row| {
        let group_scopes: String = row.get(0);
        Ok(SkillCandidateJob {
            group_scopes: serde_json::from_str(&group_scopes)?,
            group_sha256: row.get(1),
            seed_ref: row.get(2),
            cluster_sha256: row.get(3),
            recipe: row.get(4),
            already_drafted: row.get(5),
        })
    })
    .transpose()
}

pub(super) fn queue(
    tx: &mut Transaction<'_>,
    request: &NewSkillCandidateJob,
    now: i64,
) -> Result<Option<i64>> {
    let group_sha = crate::skill_candidate_group_sha256(&request.group_scopes);
    if request.group_scopes.is_empty()
        || request.group_sha256 != group_sha
        || !valid_sha256(&request.cluster_sha256)
        || !valid_sha256(&request.recipe)
    {
        return Err(invalid().into());
    }
    let exists: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM skill_candidates WHERE group_sha256=$1 AND seed_ref=$2 AND recipe=$3)",
            &[&request.group_sha256, &request.seed_ref, &request.recipe],
        )?
        .get(0);
    if exists {
        return Ok(None);
    }
    let group_scopes = serde_json::to_string(&request.group_scopes)?;
    let job_id: i64 = tx
        .query_one(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
             VALUES ($1,$2,'queued',$3,$4)
             ON CONFLICT(dedupe_key) DO UPDATE SET dedupe_key=excluded.dedupe_key RETURNING id",
            &[
                &request.dedupe_key,
                &SKILL_MINER,
                &now,
                &i64::from(crate::RETRY_ATTEMPTS),
            ],
        )?
        .get(0);
    // A job that completed without a model answer (its cluster was gone or its recipe was not
    // active) must not block the cluster when it is mined again. `attempts` is the lease fence, so
    // it only grows.
    tx.execute(
        "UPDATE jobs SET state='queued',available_at=$2,max_attempts=LEAST(attempts+$3,$4)
         WHERE id=$1 AND state='completed' AND attempts<$4 AND NOT EXISTS(SELECT 1 FROM llm_usage u
             WHERE u.job_id=jobs.id AND u.status IN ('generated','off_prem'))",
        &[
            &job_id,
            &now,
            &i64::from(crate::RETRY_ATTEMPTS),
            &i64::from(crate::MAX_TOTAL_ATTEMPTS),
        ],
    )?;
    tx.execute(
        "INSERT INTO skill_candidate_jobs(job_id,group_scopes,group_sha256,seed_ref,cluster_sha256,recipe)
         VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(job_id) DO NOTHING",
        &[&job_id, &group_scopes, &request.group_sha256, &request.seed_ref,
            &request.cluster_sha256, &request.recipe],
    )?;
    Ok(Some(job_id))
}

pub(super) fn input(
    db: &mut impl GenericClient,
    lease: &JobLease,
    now: i64,
) -> Result<Option<SkillCandidateJob>> {
    job_input(db, lease, now)
}

fn source_is_current(db: &mut impl GenericClient, source: &SkillCandidateSource) -> Result<bool> {
    match source.kind {
        SkillCandidateSourceKind::Amem => {
            let Some(entry_id) = source.reference.strip_prefix("mem:") else {
                return Ok(false);
            };
            Ok(db
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM items WHERE kind='amem' AND scope_id=$1 AND item_id=$2 AND content_sha256=$3)",
                    &[&source.project, &entry_id, &source.content_sha256],
                )?
                .get(0))
        }
        SkillCandidateSourceKind::Arev => {
            let Some(packet_id) = source.reference.strip_prefix("review:") else {
                return Ok(false);
            };
            if source.finding_id.as_deref().is_none_or(str::is_empty) {
                return Ok(false);
            }
            Ok(db
                .query_one(
                    "SELECT EXISTS(SELECT 1 FROM arev_reviews WHERE project_id=$1 AND packet_id=$2 AND content_sha256=$3)",
                    &[&source.project, &packet_id, &source.content_sha256],
                )?
                .get(0))
        }
    }
}

fn decode_row(row: &::postgres::Row, stale: bool) -> Result<(SkillCandidate, String)> {
    let producer_json: String = row.get(2);
    let scopes_json: String = row.get(3);
    let kind: String = row.get(6);
    let sources_json: String = row.get(8);
    let privacy: String = row.get(9);
    let status: String = row.get(11);
    if parse_privacy_tier(&privacy).is_none() {
        return Err(invalid().into());
    }
    Ok((
        SkillCandidate {
            id: row.get(0),
            origin: row.get(1),
            producer: serde_json::from_str::<SkillCandidateProducer>(&producer_json)?,
            group_scopes: serde_json::from_str(&scopes_json)?,
            kind: match kind.as_str() {
                "skill" => SkillCandidateKind::Skill,
                "rule" => SkillCandidateKind::Rule,
                _ => return Err(invalid().into()),
            },
            draft: row.get(7),
            sources: serde_json::from_str(&sources_json)?,
            privacy_tier: privacy,
            status: match status.as_str() {
                "pending" => SkillCandidateStatus::Pending,
                "accepted" => SkillCandidateStatus::Accepted,
                "rejected" => SkillCandidateStatus::Rejected,
                _ => return Err(invalid().into()),
            },
            stale,
            created_at: row.get(10),
            decided_at: row.get(12),
        },
        sources_json,
    ))
}

pub(super) fn finish(
    tx: &mut Transaction<'_>,
    lease: &JobLease,
    candidate: Option<&NewSkillCandidate>,
    now: i64,
) -> Result<JobFinish> {
    let locked = tx.query_opt(
        "SELECT id FROM jobs WHERE id=$1 AND attempts=$2 AND state='leased' AND leased_until>$3 AND kind=$4 FOR UPDATE",
        &[&lease.id, &i64::from(lease.attempt), &now, &SKILL_MINER],
    )?.is_some();
    if !locked {
        return Ok(JobFinish::LeaseLost);
    }
    let Some(job) = job_input(tx, lease, now)? else {
        return Ok(JobFinish::LeaseLost);
    };
    if let Some(candidate) = candidate {
        let projects = job
            .group_scopes
            .iter()
            .filter(|scope| scope.kind == ScopeKind::Project)
            .map(|scope| scope.id.as_str())
            .collect::<BTreeSet<_>>();
        if candidate.group_scopes != job.group_scopes
            || candidate.group_sha256 != job.group_sha256
            || candidate.seed_ref != job.seed_ref
            || candidate.recipe != job.recipe
            || crate::skill_candidate_group_sha256(&candidate.group_scopes)
                != candidate.group_sha256
            || candidate.sources.len() > crate::MAX_SKILL_CANDIDATE_SOURCES
            || !supports_rule(&candidate.sources)
            || candidate.sources.iter().any(|source| {
                !projects.contains(source.project.as_str()) || !valid_sha256(&source.content_sha256)
            })
        {
            return Err(invalid().into());
        }
        let mut unique = BTreeSet::new();
        let duplicate = candidate
            .sources
            .iter()
            .any(|source| !unique.insert(source.episode_id.as_str()));
        let mut current = true;
        for source in &candidate.sources {
            current &= source_is_current(tx, source)?;
        }
        if !duplicate && current {
            let group_scopes = serde_json::to_string(&candidate.group_scopes)?;
            let producer = serde_json::to_string(&candidate.producer)?;
            let sources = serde_json::to_string(&candidate.sources)?;
            let id = candidate_id(
                &candidate.group_sha256,
                &candidate.seed_ref,
                &candidate.recipe,
            );
            tx.execute(
                "INSERT INTO skill_candidates(candidate_id,origin,producer,group_scopes,group_sha256,seed_ref,recipe,kind,draft,sources,privacy_tier,status,created_at,decided_at)
                 VALUES ($1,'model-derived',$2,$3,$4,$5,$6,$7,$8,$9,$10,'pending',$11,NULL)
                 ON CONFLICT(group_sha256,seed_ref,recipe) DO NOTHING",
                &[&id, &producer, &group_scopes, &candidate.group_sha256, &candidate.seed_ref,
                    &candidate.recipe, &candidate.kind.as_str(), &candidate.draft, &sources,
                    &privacy_tier_name(candidate.privacy_tier), &candidate.producer.created_at],
            )?;
        }
    }
    tx.execute(
        "UPDATE jobs SET state='completed',leased_until=NULL,error_class=NULL WHERE id=$1",
        &[&lease.id],
    )?;
    Ok(JobFinish::Completed)
}

fn load_candidate(db: &mut impl GenericClient, id: &str) -> Result<Option<SkillCandidate>> {
    let row = db.query_opt(
        "SELECT candidate_id,origin,producer,group_scopes,group_sha256,seed_ref,kind,draft,sources,privacy_tier,created_at,status,decided_at
         FROM skill_candidates WHERE candidate_id=$1",
        &[&id],
    )?;
    let Some(row) = row else { return Ok(None) };
    let (mut candidate, sources_json) = decode_row(&row, false)?;
    for source in serde_json::from_str::<Vec<SkillCandidateSource>>(&sources_json)? {
        if !source_is_current(db, &source)? {
            candidate.stale = true;
            break;
        }
    }
    Ok(Some(candidate))
}

pub(super) fn list(db: &mut impl GenericClient, limit: u32) -> Result<Vec<SkillCandidate>> {
    let ids = db
        .query(
            "SELECT candidate_id FROM skill_candidates ORDER BY created_at DESC,candidate_id DESC LIMIT $1",
            &[&i64::from(limit.min(1000))],
        )?
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>();
    ids.iter()
        .map(|id| load_candidate(db, id)?.ok_or_else(|| invalid().into()))
        .collect()
}

pub(super) fn list_for_group(
    db: &mut impl GenericClient,
    group_sha256: &str,
    after_id: Option<&str>,
) -> Result<Vec<SkillCandidate>> {
    let ids = db
        .query(
            "SELECT candidate_id FROM skill_candidates
             WHERE group_sha256=$1 AND ($2::text IS NULL OR candidate_id>$2)
             ORDER BY candidate_id LIMIT $3",
            &[
                &group_sha256,
                &after_id,
                &i64::from(crate::MAX_SKILL_CANDIDATE_PAGE),
            ],
        )?
        .into_iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>();
    ids.iter()
        .map(|id| load_candidate(db, id)?.ok_or_else(|| invalid().into()))
        .collect()
}

pub(super) fn decide(
    tx: &mut Transaction<'_>,
    id: &str,
    status: SkillCandidateStatus,
    now: i64,
) -> Result<Option<SkillCandidate>> {
    if status == SkillCandidateStatus::Pending {
        return Err(invalid().into());
    }
    let changed = tx.execute(
        "UPDATE skill_candidates SET status=$2,decided_at=$3 WHERE candidate_id=$1",
        &[&id, &status.as_str(), &now],
    )?;
    if changed == 0 {
        Ok(None)
    } else {
        load_candidate(tx, id)
    }
}

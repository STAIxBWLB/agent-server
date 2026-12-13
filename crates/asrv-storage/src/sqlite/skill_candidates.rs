use std::{collections::BTreeSet, io};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use crate::{
    JobFinish, JobLease, NewSkillCandidate, NewSkillCandidateJob, SKILL_MINER, SkillCandidate,
    SkillCandidateJob, SkillCandidateKind, SkillCandidateSource, SkillCandidateSourceKind,
    SkillCandidateStatus,
    skill_candidates::{
        candidate_id, parse_privacy_tier, privacy_tier_name, supports_rule, valid_sha256,
    },
};

use super::super::Result;

pub(super) const SCHEMA: &str = "
CREATE TABLE skill_candidate_jobs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    group_scopes TEXT NOT NULL,
    group_sha256 TEXT NOT NULL CHECK(length(group_sha256)=64),
    seed_ref TEXT NOT NULL,
    cluster_sha256 TEXT NOT NULL CHECK(length(cluster_sha256)=64),
    recipe TEXT NOT NULL CHECK(length(recipe)=64)
) STRICT;
CREATE INDEX skill_candidate_jobs_cluster ON skill_candidate_jobs(group_sha256,seed_ref,recipe);
CREATE TABLE skill_candidates (
    candidate_id TEXT PRIMARY KEY NOT NULL CHECK(length(candidate_id)=64),
    origin TEXT NOT NULL CHECK(origin='model-derived'),
    producer TEXT NOT NULL,
    group_scopes TEXT NOT NULL,
    group_sha256 TEXT NOT NULL CHECK(length(group_sha256)=64),
    seed_ref TEXT NOT NULL,
    recipe TEXT NOT NULL CHECK(length(recipe)=64),
    kind TEXT NOT NULL CHECK(kind IN ('skill','rule')),
    draft TEXT NOT NULL CHECK(length(draft)>0 AND length(draft)<=16384),
    sources TEXT NOT NULL,
    privacy_tier TEXT NOT NULL CHECK(privacy_tier IN ('standard','private','pii')),
    status TEXT NOT NULL CHECK(status IN ('pending','accepted','rejected')),
    created_at INTEGER NOT NULL,
    decided_at INTEGER,
    UNIQUE(group_sha256,seed_ref,recipe)
) STRICT;
CREATE INDEX skill_candidates_status_created ON skill_candidates(status,created_at DESC,candidate_id);
";

pub(super) fn purge_amem_sources(
    tx: &Transaction<'_>,
    project: &str,
    item: Option<&str>,
) -> Result<()> {
    tx.execute(
        "DELETE FROM skill_candidates
         WHERE EXISTS (
             SELECT 1 FROM json_each(skill_candidates.sources) AS source
             WHERE json_extract(source.value,'$.kind')='amem'
               AND json_extract(source.value,'$.project')=?1
               AND (?2 IS NULL OR json_extract(source.value,'$.reference')='mem:'||?2)
         )",
        params![project, item],
    )?;
    Ok(())
}

fn invalid() -> io::Error {
    io::Error::other("invalid skill candidate record")
}

pub(super) fn queue(
    db: &mut Connection,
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
    let group_scopes = serde_json::to_string(&request.group_scopes)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let exists = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM skill_candidates WHERE group_sha256=?1 AND seed_ref=?2 AND recipe=?3)",
        params![request.group_sha256, request.seed_ref, request.recipe],
        |row| row.get::<_, bool>(0),
    )?;
    if exists {
        tx.commit()?;
        return Ok(None);
    }
    let job_id = match tx
        .query_row(
            "SELECT id FROM jobs WHERE dedupe_key=?1",
            [&request.dedupe_key],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
    {
        Some(id) => {
            // A job that completed without a model answer (its cluster was gone or its recipe
            // was not active) must not block the cluster when it is mined again. `attempts` is
            // the lease fence, so it only grows.
            tx.execute(
                "UPDATE jobs SET state='queued',available_at=?2,max_attempts=min(attempts+?3,?4)
                 WHERE id=?1 AND state='completed' AND attempts<?4 AND NOT EXISTS(SELECT 1 FROM llm_usage_log u
                     WHERE u.job_id=jobs.id AND u.status IN ('generated','off_prem'))",
                params![id, now, crate::RETRY_ATTEMPTS, crate::MAX_TOTAL_ATTEMPTS],
            )?;
            id
        }
        None => tx.query_row(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
             VALUES (?1,?2,'queued',?3,?4) RETURNING id",
            params![request.dedupe_key, SKILL_MINER, now, crate::RETRY_ATTEMPTS],
            |row| row.get(0),
        )?,
    };
    tx.execute(
        "INSERT INTO skill_candidate_jobs(job_id,group_scopes,group_sha256,seed_ref,cluster_sha256,recipe)
         VALUES (?1,?2,?3,?4,?5,?6) ON CONFLICT(job_id) DO NOTHING",
        params![job_id, group_scopes, request.group_sha256, request.seed_ref,
            request.cluster_sha256, request.recipe],
    )?;
    tx.commit()?;
    Ok(Some(job_id))
}

pub(super) fn input(
    db: &Connection,
    lease: &JobLease,
    now: i64,
) -> Result<Option<SkillCandidateJob>> {
    let job = db
        .query_row(
            "SELECT h.group_scopes,h.group_sha256,h.seed_ref,h.cluster_sha256,h.recipe,
                    EXISTS(SELECT 1 FROM skill_candidates c WHERE c.group_sha256=h.group_sha256
                        AND c.seed_ref=h.seed_ref AND c.recipe=h.recipe)
             FROM jobs j JOIN skill_candidate_jobs h ON h.job_id=j.id
             WHERE j.id=?1 AND j.kind=?2 AND j.attempts=?3 AND j.state='leased' AND j.leased_until>?4",
            params![lease.id, SKILL_MINER, lease.attempt, now],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, bool>(5)?,
                ))
            },
        )
        .optional()?;
    job.map(
        |(scopes, group_sha256, seed_ref, cluster_sha256, recipe, already_drafted)| {
            let group_scopes = serde_json::from_str(&scopes)?;
            Ok(SkillCandidateJob {
                group_scopes,
                group_sha256,
                seed_ref,
                cluster_sha256,
                recipe,
                already_drafted,
            })
        },
    )
    .transpose()
}

fn source_is_current(db: &Connection, source: &SkillCandidateSource) -> Result<bool> {
    let current = match source.kind {
        SkillCandidateSourceKind::Amem => {
            let Some(entry_id) = source.reference.strip_prefix("mem:") else {
                return Ok(false);
            };
            db.query_row(
                "SELECT EXISTS(SELECT 1 FROM amem_entries WHERE project_id=?1 AND entry_id=?2 AND content_sha256=?3)",
                params![source.project, entry_id, source.content_sha256],
                |row| row.get(0),
            )?
        }
        SkillCandidateSourceKind::Arev => {
            let Some(packet_id) = source.reference.strip_prefix("review:") else {
                return Ok(false);
            };
            source.finding_id.as_deref().is_some_and(|finding_id| !finding_id.is_empty())
                && db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM arev_reviews WHERE project_id=?1 AND packet_id=?2 AND content_sha256=?3)",
                    params![source.project, packet_id, source.content_sha256],
                    |row| row.get(0),
                )?
        }
    };
    Ok(current)
}

fn row_to_candidate(row: &rusqlite::Row<'_>, stale: bool) -> rusqlite::Result<SkillCandidate> {
    let group_scopes: String = row.get(3)?;
    let sources: String = row.get(8)?;
    let kind: String = row.get(6)?;
    let state: String = row.get(11)?;
    let privacy: String = row.get(9)?;
    let producer: String = row.get(2)?;
    if parse_privacy_tier(&privacy).is_none() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(SkillCandidate {
        id: row.get(0)?,
        origin: row.get(1)?,
        producer: serde_json::from_str(&producer).map_err(|_| rusqlite::Error::InvalidQuery)?,
        group_scopes: serde_json::from_str(&group_scopes)
            .map_err(|_| rusqlite::Error::InvalidQuery)?,
        kind: match kind.as_str() {
            "skill" => SkillCandidateKind::Skill,
            "rule" => SkillCandidateKind::Rule,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        draft: row.get(7)?,
        sources: serde_json::from_str(&sources).map_err(|_| rusqlite::Error::InvalidQuery)?,
        privacy_tier: privacy,
        status: match state.as_str() {
            "pending" => SkillCandidateStatus::Pending,
            "accepted" => SkillCandidateStatus::Accepted,
            "rejected" => SkillCandidateStatus::Rejected,
            _ => return Err(rusqlite::Error::InvalidQuery),
        },
        stale,
        created_at: row.get(10)?,
        decided_at: row.get(12)?,
    })
}

const CANDIDATE_COLUMNS: &str = "candidate_id,origin,producer,group_scopes,group_sha256,seed_ref,kind,draft,sources,privacy_tier,created_at,status,decided_at";

fn load_candidate(db: &Connection, id: &str) -> Result<Option<SkillCandidate>> {
    let row = db
        .query_row(
            &format!("SELECT {CANDIDATE_COLUMNS} FROM skill_candidates WHERE candidate_id=?1"),
            [id],
            |row| {
                let sources: String = row.get(8)?;
                Ok((row_to_candidate(row, false)?, sources))
            },
        )
        .optional()?;
    row.map(|(mut candidate, sources)| {
        let sources: Vec<SkillCandidateSource> = serde_json::from_str(&sources)?;
        for source in &sources {
            if !source_is_current(db, source)? {
                candidate.stale = true;
                break;
            }
        }
        Ok(candidate)
    })
    .transpose()
}

pub(super) fn finish(
    db: &mut Connection,
    lease: &JobLease,
    candidate: Option<&NewSkillCandidate>,
    now: i64,
) -> Result<JobFinish> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let Some(job) = input(&tx, lease, now)? else {
        tx.commit()?;
        return Ok(JobFinish::LeaseLost);
    };
    if let Some(candidate) = candidate {
        let projects = job
            .group_scopes
            .iter()
            .filter(|scope| scope.kind == crate::ScopeKind::Project)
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
            current &= source_is_current(&tx, source)?;
        }
        if duplicate || !current {
            // Inputs that disappeared or changed between generation and persistence are dropped.
        } else {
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
                 VALUES (?1,'model-derived',?2,?3,?4,?5,?6,?7,?8,?9,?10,'pending',?11,NULL)
                 ON CONFLICT(group_sha256,seed_ref,recipe) DO NOTHING",
                params![id, producer, group_scopes, candidate.group_sha256, candidate.seed_ref, candidate.recipe,
                    candidate.kind.as_str(), candidate.draft, sources, privacy_tier_name(candidate.privacy_tier),
                    candidate.producer.created_at],
            )?;
        }
    }
    let completed = tx.execute(
        "UPDATE jobs SET state='completed',leased_until=NULL,error_class=NULL,enrichment_error_class=NULL
         WHERE id=?1 AND attempts=?2 AND state='leased' AND leased_until>?3 AND kind=?4",
        params![lease.id, lease.attempt, now, SKILL_MINER],
    )? == 1;
    tx.commit()?;
    Ok(if completed {
        JobFinish::Completed
    } else {
        JobFinish::LeaseLost
    })
}

pub(super) fn list(db: &Connection, limit: u32) -> Result<Vec<SkillCandidate>> {
    let ids = {
        let mut statement = db.prepare(
            "SELECT candidate_id FROM skill_candidates ORDER BY created_at DESC,candidate_id DESC LIMIT ?1",
        )?;
        statement
            .query_map([i64::from(limit.min(1000))], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    ids.iter()
        .map(|id| load_candidate(db, id)?.ok_or_else(|| invalid().into()))
        .collect()
}

pub(super) fn list_for_group(
    db: &Connection,
    group_sha256: &str,
    after_id: Option<&str>,
) -> Result<Vec<SkillCandidate>> {
    let ids = {
        let mut statement = db.prepare(
            "SELECT candidate_id FROM skill_candidates
             WHERE group_sha256=?1 AND (?2 IS NULL OR candidate_id>?2)
             ORDER BY candidate_id LIMIT ?3",
        )?;
        statement
            .query_map(
                params![
                    group_sha256,
                    after_id,
                    i64::from(crate::MAX_SKILL_CANDIDATE_PAGE)
                ],
                |row| row.get::<_, String>(0),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    ids.iter()
        .map(|id| load_candidate(db, id)?.ok_or_else(|| invalid().into()))
        .collect()
}

pub(super) fn decide(
    db: &mut Connection,
    id: &str,
    next: SkillCandidateStatus,
    now: i64,
) -> Result<Option<SkillCandidate>> {
    if next == SkillCandidateStatus::Pending {
        return Err(invalid().into());
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = tx.execute(
        "UPDATE skill_candidates SET status=?2,decided_at=?3 WHERE candidate_id=?1",
        params![id, next.as_str(), now],
    )?;
    let candidate = if changed == 1 {
        load_candidate(&tx, id)?
    } else {
        None
    };
    tx.commit()?;
    Ok(candidate)
}

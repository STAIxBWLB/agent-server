use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    JobLease, NewProposal, PrivacyTier, ProposalTarget, Result, VMEM_ENRICH, VmemEnrichmentInput,
    VmemEnrichmentRecipe,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE vmem_enrichment_jobs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id),
    recipe TEXT NOT NULL,
    vault_id TEXT NOT NULL,
    stem TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    privacy_tier TEXT NOT NULL,
    UNIQUE (recipe, vault_id, stem, content_sha256, privacy_tier)
) STRICT;
ALTER TABLE vector_deltas ADD COLUMN created_at INTEGER;
ALTER TABLE vector_deltas ADD COLUMN upstream_model TEXT;
ALTER TABLE jobs ADD COLUMN enrichment_error_class TEXT CHECK (
    enrichment_error_class IN ('provider_model_mismatch', 'enrichment_input', 'enrichment_response', 'enrichment_config', 'enrichment_auth')
);
";

pub(super) const DEAD_JOB_COOLDOWN_SECONDS: i64 = 300;
pub(super) const ATTEMPTS_PER_ROUND: u32 = 3;

struct Candidate {
    vault: String,
    stem: String,
    sha: String,
    privacy: String,
    predecessor: Option<i64>,
}

fn has_backlog(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM vmem_enrichment_jobs e JOIN jobs j ON j.id=e.job_id
            WHERE j.state IN ('queued', 'leased', 'failed'))",
        [],
        |row| row.get(0),
    )?)
}

fn candidates(
    db: &Connection,
    recipe: &VmemEnrichmentRecipe<'_>,
    now: i64,
) -> Result<Vec<Candidate>> {
    let mut statement = db.prepare(
        "SELECT n.vault_id, n.stem, n.content_sha256, n.privacy_tier, e.job_id
         FROM vmem_notes n
         LEFT JOIN vmem_enrichment_jobs e ON e.recipe=?1 AND e.vault_id=n.vault_id
           AND e.stem=n.stem AND e.content_sha256=n.content_sha256 AND e.privacy_tier=n.privacy_tier
         LEFT JOIN jobs j ON j.id=e.job_id
         WHERE e.job_id IS NULL OR (j.state='dead_letter' AND j.available_at<=?2
           AND ((j.enrichment_error_class IS NULL AND j.error_class IN ('transient','lease_expired'))
             OR j.enrichment_error_class='enrichment_auth')
           AND j.attempts <= ?3)
         ORDER BY (e.job_id IS NOT NULL), n.id LIMIT 32",
    )?;
    Ok(statement
        .query_map(
            params![
                recipe.fingerprint,
                now.saturating_sub(DEAD_JOB_COOLDOWN_SECONDS),
                u32::MAX - ATTEMPTS_PER_ROUND
            ],
            |row| {
                Ok(Candidate {
                    vault: row.get(0)?,
                    stem: row.get(1)?,
                    sha: row.get(2)?,
                    privacy: row.get(3)?,
                    predecessor: row.get(4)?,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(super) fn queue(
    db: &mut Connection,
    recipe: &VmemEnrichmentRecipe<'_>,
    now: i64,
) -> Result<()> {
    if has_backlog(db)? || candidates(db, recipe, now)?.is_empty() {
        return Ok(());
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if has_backlog(&tx)? {
        return Ok(());
    }
    for Candidate {
        vault,
        stem,
        sha,
        privacy,
        predecessor,
    } in candidates(&tx, recipe, now)?
    {
        if let Some(job_id) = predecessor {
            // Extend the attempt budget without resetting the lease fence or duplicating the job.
            tx.execute(
                "UPDATE jobs SET state='queued', available_at=?2, max_attempts=attempts+?3,
                    error_class=NULL, enrichment_error_class=NULL
                 WHERE id=?1 AND state='dead_letter'",
                params![job_id, now, ATTEMPTS_PER_ROUND],
            )?;
            continue;
        }
        let key = serde_json::to_string(&(
            VMEM_ENRICH,
            recipe.fingerprint,
            &vault,
            &stem,
            &sha,
            &privacy,
        ))?;
        let id: i64 = tx.query_row(
            "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
             VALUES (?1,?2,'queued',?3,?4) RETURNING id",
            params![key, VMEM_ENRICH, now, ATTEMPTS_PER_ROUND],
            |row| row.get(0),
        )?;
        tx.execute(
            "INSERT INTO vmem_enrichment_jobs VALUES (?1,?2,?3,?4,?5,?6)",
            params![id, recipe.fingerprint, vault, stem, sha, privacy],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn input(
    db: &Connection,
    lease: &JobLease,
    now: i64,
) -> Result<Option<VmemEnrichmentInput>> {
    let row = db
        .query_row(
            "SELECT e.recipe,e.vault_id,e.stem,e.content_sha256,f.body,e.privacy_tier
         FROM vmem_enrichment_jobs e JOIN jobs j ON j.id=e.job_id
         JOIN vmem_notes n ON n.vault_id=e.vault_id AND n.stem=e.stem
           AND n.content_sha256=e.content_sha256 AND n.privacy_tier=e.privacy_tier
         JOIN fts_items f ON f.rowid=n.id
         WHERE j.id=?1 AND j.attempts=?2 AND j.state='leased' AND j.leased_until>?3",
            params![lease.id, lease.attempt, now],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get::<_, String>(5)?,
                ))
            },
        )
        .optional()?;
    row.map(|(recipe, vault, stem, sha256, body, tier)| {
        let privacy_tier = match tier.as_str() {
            "standard" => PrivacyTier::Standard,
            "private" => PrivacyTier::Private,
            "pii" => PrivacyTier::Pii,
            _ => return Err(std::io::Error::other("invalid indexed privacy tier").into()),
        };
        Ok(VmemEnrichmentInput {
            recipe,
            vault,
            stem,
            sha256,
            body,
            privacy_tier,
        })
    })
    .transpose()
}

pub(super) fn finish(
    db: &mut Connection,
    lease: &JobLease,
    drafts: &[NewProposal],
    now: i64,
) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let input = input(&tx, lease, now)?;
    let completed = tx.execute(
        "UPDATE jobs SET state='completed', leased_until=NULL, error_class=NULL
         WHERE id=?1 AND attempts=?2 AND state='leased' AND leased_until>?3 AND kind=?4",
        params![lease.id, lease.attempt, now, VMEM_ENRICH],
    )? == 1;
    if completed && let Some(input) = input {
        for draft in drafts {
            if draft.target != ProposalTarget::Vmem
                || draft.scope != input.vault
                || draft.expected_sha.as_deref() != Some(&input.sha256)
                || !draft
                    .source_refs
                    .iter()
                    .any(|source| source.id == input.stem && source.sha256 == input.sha256)
            {
                return Err(crate::ProposalError::Invalid.into());
            }
            let mut current = true;
            for source in &draft.source_refs {
                current &= tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM vmem_notes
                        WHERE vault_id=?1 AND stem=?2 AND content_sha256=?3)",
                    params![input.vault, source.id, source.sha256],
                    |row| row.get::<_, bool>(0),
                )?;
            }
            if current {
                super::proposals::insert_in_transaction(&tx, draft)?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EMBED_BATCH, IndexItem, ItemKey, ItemScope, JobErrorClass, NewJob, SqliteStorageBackend,
        StorageBackend,
    };
    use std::time::Duration;

    const LEASE: Duration = Duration::from_secs(30);

    fn seed(storage: &SqliteStorageBackend, stem: &str) {
        storage
            .upsert_items(&[IndexItem {
                key: &ItemKey {
                    scope: ItemScope::Vmem,
                    scope_id: "vault".into(),
                    item_id: stem.into(),
                },
                machine_id: "fixture",
                session_id: None,
                content_sha256: &"a".repeat(64),
                body: "fixture",
                privacy_tier: PrivacyTier::Standard,
            }])
            .unwrap();
    }

    #[test]
    fn dead_revision_reuses_the_job_and_preserves_the_lease_fence() {
        let dir = tempfile::tempdir().unwrap();
        let storage = SqliteStorageBackend::open(dir.path()).unwrap();
        let recipe = VmemEnrichmentRecipe {
            fingerprint: "fixture",
        };
        seed(&storage, "source");
        storage.queue_vmem_enrichment(&recipe, 100).unwrap();
        let mut previous: Option<JobLease> = None;
        for (attempt, time) in [(1, 100), (2, 102), (3, 106)] {
            let lease = storage.lease_next_job(time, LEASE).unwrap().unwrap();
            assert_eq!(lease.attempt, attempt);
            if let Some(previous) = &previous {
                assert_eq!(lease.id, previous.id);
            }
            previous = Some(lease.clone());
            assert!(
                storage
                    .fail_job(&lease, time, JobErrorClass::Transient)
                    .unwrap()
            );
        }
        assert_eq!(storage.list_dead_letter_jobs(10).unwrap().len(), 1);
        let ready_at = 114 + DEAD_JOB_COOLDOWN_SECONDS;
        storage
            .queue_vmem_enrichment(&recipe, ready_at - 1)
            .unwrap();
        assert!(
            storage
                .lease_next_job(ready_at - 1, LEASE)
                .unwrap()
                .is_none()
        );
        seed(&storage, "never-attempted");
        storage.queue_vmem_enrichment(&recipe, ready_at).unwrap();
        let fresh = storage.lease_next_job(ready_at, LEASE).unwrap().unwrap();
        assert_eq!(fresh.attempt, 1);
        assert_eq!(
            storage
                .vmem_enrichment_input(&fresh, ready_at)
                .unwrap()
                .unwrap()
                .stem,
            "never-attempted"
        );
        storage
            .finish_vmem_enrichment(&fresh, &[], ready_at)
            .unwrap();
        let retry = storage.lease_next_job(ready_at, LEASE).unwrap().unwrap();
        let previous = previous.unwrap();
        assert_eq!(retry.id, previous.id);
        assert_eq!(retry.attempt, 4);
        assert!(!storage.complete_job(&previous, ready_at).unwrap());
        assert_eq!(
            storage
                .vmem_enrichment_input(&retry, ready_at)
                .unwrap()
                .unwrap()
                .stem,
            "source"
        );
        assert!(storage.list_dead_letter_jobs(10).unwrap().is_empty());
    }

    #[test]
    fn worker_skips_enrichment_without_a_provider_and_prefers_later_embedding_jobs() {
        let dir = tempfile::tempdir().unwrap();
        let storage = SqliteStorageBackend::open(dir.path()).unwrap();
        let recipe = VmemEnrichmentRecipe {
            fingerprint: "fixture",
        };
        seed(&storage, "first");
        storage.queue_vmem_enrichment(&recipe, 100).unwrap();
        seed(&storage, "second");
        storage.queue_vmem_enrichment(&recipe, 101).unwrap();
        assert_eq!(storage.stats().unwrap().jobs.queued, 1);

        for time in 101..105 {
            assert!(
                storage
                    .lease_worker_job(time, LEASE, false)
                    .unwrap()
                    .is_none()
            );
        }
        let embedding_id = storage
            .enqueue_job(
                NewJob {
                    dedupe_key: "embedding",
                    kind: EMBED_BATCH,
                    max_attempts: 3,
                },
                105,
            )
            .unwrap();
        let embedding = storage.lease_worker_job(105, LEASE, true).unwrap().unwrap();
        assert_eq!(embedding.id, embedding_id);
        assert!(storage.complete_job(&embedding, 105).unwrap());

        let enrichment = storage.lease_worker_job(106, LEASE, true).unwrap().unwrap();
        assert_eq!(enrichment.kind, VMEM_ENRICH);
        assert_eq!(enrichment.attempt, 1);
        storage
            .finish_vmem_enrichment(&enrichment, &[], 106)
            .unwrap();
        storage.queue_vmem_enrichment(&recipe, 107).unwrap();
        assert_eq!(storage.stats().unwrap().jobs.queued, 1);
    }
}

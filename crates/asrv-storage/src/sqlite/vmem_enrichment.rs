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
";

pub(super) fn queue(
    db: &mut Connection,
    recipe: &VmemEnrichmentRecipe<'_>,
    now: i64,
) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let candidates = {
        let mut statement = tx.prepare(
            "SELECT n.vault_id, n.stem, n.content_sha256, n.privacy_tier
             FROM vmem_notes n
             WHERE NOT EXISTS (
                 SELECT 1 FROM vmem_enrichment_jobs e WHERE e.recipe=?1 AND e.vault_id=n.vault_id
                 AND e.stem=n.stem AND e.content_sha256=n.content_sha256 AND e.privacy_tier=n.privacy_tier
             )
             ORDER BY n.id LIMIT 32",
        )?;
        statement
            .query_map([recipe.fingerprint], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for (vault, stem, sha, privacy) in candidates {
        // A serialized tuple distinguishes every scope and identity without delimiter ambiguity.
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
             VALUES (?1,?2,'queued',?3,3) RETURNING id",
            params![key, VMEM_ENRICH, now],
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

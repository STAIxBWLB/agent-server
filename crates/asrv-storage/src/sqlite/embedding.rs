use std::io;

use asrv_index::HybridIndex;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    EMBED_BATCH, EmbeddingCandidate, EmbeddingItemFailure, EmbeddingNamespace, EmbeddingOutcome,
    EmbeddingResult, EmbeddingStage, EmbeddingStageError, ItemKey, ItemScope, ItemVector, JobLease,
    PrivacyTier, Result,
};

pub(super) const SCHEMA: &str = "
ALTER TABLE jobs RENAME TO jobs_v2;
CREATE TABLE jobs (
    id INTEGER PRIMARY KEY,
    dedupe_key TEXT UNIQUE NOT NULL,
    kind TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'leased', 'completed', 'failed', 'dead_letter')),
    available_at INTEGER NOT NULL,
    leased_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0 AND attempts <= max_attempts),
    error_class TEXT CHECK (error_class IN ('unsupported_kind', 'lease_expired', 'transient',
        'embedding_config', 'embedding_client', 'embedding_response', 'embedding_transient')),
    CHECK ((state = 'leased') = (leased_until IS NOT NULL))
) STRICT;
INSERT INTO jobs SELECT * FROM jobs_v2;
DROP TABLE jobs_v2;
CREATE INDEX jobs_available ON jobs (state, available_at, id);
CREATE INDEX jobs_leased_until ON jobs (leased_until) WHERE state = 'leased';
CREATE TABLE embedding_stages (
    namespace_id TEXT PRIMARY KEY NOT NULL,
    provider TEXT NOT NULL,
    on_prem INTEGER NOT NULL CHECK (on_prem IN (0, 1)),
    job_id INTEGER UNIQUE NOT NULL REFERENCES jobs(id),
    upstream_model TEXT
) STRICT;
CREATE TABLE embedding_outcomes (
    namespace_id TEXT NOT NULL REFERENCES embedding_stages(namespace_id),
    kind TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('written', 'skipped_off_prem', 'failed_empty_input', 'failed_input_rejected', 'failed_invalid_vector')),
    PRIMARY KEY (namespace_id, kind, scope_id, item_id)
) STRICT;
CREATE TABLE active_embedding_namespace (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    namespace_id TEXT NOT NULL REFERENCES embedding_stages(namespace_id)
) STRICT;
CREATE VIEW embedding_source AS
    SELECT f.kind, f.scope_id, f.item_id, f.content_sha256, a.privacy_tier, f.body
      FROM amem_entries a JOIN fts_items f ON f.rowid = -a.id
    UNION ALL
    SELECT f.kind, f.scope_id, f.item_id, f.content_sha256, v.privacy_tier, f.body
      FROM vmem_notes v JOIN fts_items f ON f.rowid = v.id;
";

// A skip only covers restricted inputs for an off-prem stage. A written result
// also needs a vector for the current revision and must still be eligible.
const UNCOVERED: &str = "
 FROM embedding_source AS s
 LEFT JOIN embedding_outcomes AS o
   ON o.namespace_id = ?1 AND o.kind = s.kind AND o.scope_id = s.scope_id
  AND o.item_id = s.item_id AND o.content_sha256 = s.content_sha256
 LEFT JOIN item_vectors AS v
   ON v.namespace_id = ?1 AND v.kind = s.kind AND v.scope_id = s.scope_id
  AND v.item_id = s.item_id AND v.content_sha256 = s.content_sha256
 WHERE CASE WHEN ?2 OR s.privacy_tier = 'standard'
            THEN CASE WHEN o.status IN ('failed_empty_input', 'failed_input_rejected', 'failed_invalid_vector')
                      THEN 0 ELSE o.status IS NOT 'written' OR v.namespace_id IS NULL END
            ELSE o.status IS NOT 'skipped_off_prem'
       END";

pub(super) fn stage(db: &mut Connection, stage: &EmbeddingStage, now: i64) -> Result<i64> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let active: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM active_embedding_namespace WHERE namespace_id = ?1)",
        [&stage.namespace_id],
        |row| row.get(0),
    )?;
    if active {
        return Err(EmbeddingStageError::ActiveNamespace.into());
    }
    let job_id = tx.query_row(
        "INSERT INTO jobs(dedupe_key, kind, state, available_at, max_attempts)
         VALUES (?1, ?2, 'queued', ?3, 3)
         ON CONFLICT(dedupe_key) DO UPDATE SET
           max_attempts = CASE WHEN state IN ('completed', 'dead_letter') THEN attempts + 3 ELSE max_attempts END,
           available_at = CASE WHEN state IN ('completed', 'dead_letter') THEN ?3 ELSE available_at END,
           error_class = CASE WHEN state IN ('completed', 'dead_letter') THEN NULL ELSE error_class END,
           state = CASE WHEN state IN ('completed', 'dead_letter') THEN 'queued' ELSE state END
         RETURNING id",
        params![format!("embed_batch:{}", stage.namespace_id), EMBED_BATCH, now],
        |row| row.get(0),
    )?;
    let count = tx.execute(
        "INSERT INTO embedding_stages(namespace_id, provider, on_prem, job_id)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(namespace_id) DO UPDATE SET job_id = excluded.job_id
         WHERE provider = excluded.provider AND on_prem = excluded.on_prem",
        params![stage.namespace_id, stage.provider, stage.on_prem, job_id],
    )?;
    if count == 0 {
        return Err(EmbeddingStageError::ProviderConflict.into());
    }
    tx.commit()?;
    Ok(job_id)
}

pub(super) fn load(db: &Connection, job_id: i64) -> Result<Option<EmbeddingStage>> {
    Ok(db
        .query_row(
            "SELECT stage.namespace_id, provider, on_prem, upstream_model,
                    (SELECT COUNT(*) FROM embedding_outcomes o JOIN embedding_source s
                       ON o.kind = s.kind AND o.scope_id = s.scope_id AND o.item_id = s.item_id
                      AND o.content_sha256 = s.content_sha256
                     WHERE o.namespace_id = stage.namespace_id AND o.status GLOB 'failed_*'
                       AND (stage.on_prem OR s.privacy_tier = 'standard'))
             FROM embedding_stages stage WHERE job_id = ?1",
            [job_id],
            |row| {
                Ok(EmbeddingStage {
                    namespace_id: row.get(0)?,
                    provider: row.get(1)?,
                    on_prem: row.get(2)?,
                    upstream_model: row.get(3)?,
                    // SQLite COUNT returns a nonnegative signed integer.
                    failed_items: row.get::<_, i64>(4)? as u64,
                })
            },
        )
        .optional()?)
}

pub(super) fn candidates(
    db: &Connection,
    stage: &EmbeddingStage,
    limit: u32,
) -> Result<Vec<EmbeddingCandidate>> {
    let mut statement = db.prepare(&format!(
        "SELECT s.kind, s.scope_id, s.item_id, s.content_sha256, s.privacy_tier,
                CASE WHEN ?2 OR s.privacy_tier = 'standard' THEN s.body ELSE '' END
         {UNCOVERED} LIMIT ?3"
    ))?;
    let rows = statement.query_map(params![stage.namespace_id, stage.on_prem, limit], |row| {
        let scope = match row.get_ref(0)?.as_str()? {
            "amem" => ItemScope::Amem,
            "vmem" => ItemScope::Vmem,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        let privacy_tier = match row.get_ref(4)?.as_str()? {
            "standard" => PrivacyTier::Standard,
            "private" => PrivacyTier::Private,
            "pii" => PrivacyTier::Pii,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        Ok(EmbeddingCandidate {
            key: ItemKey {
                scope,
                scope_id: row.get(1)?,
                item_id: row.get(2)?,
            },
            content_sha256: row.get(3)?,
            privacy_tier,
            body: row.get(5)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

pub(super) fn finish(
    db: &mut Connection,
    lease: &JobLease,
    namespace: &EmbeddingNamespace<'_>,
    results: &[EmbeddingResult<'_>],
    now: i64,
) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let stage: Option<(String, bool, Option<String>)> = tx
        .query_row(
            "SELECT s.namespace_id, s.on_prem, s.upstream_model FROM embedding_stages s
         JOIN jobs j ON j.id = s.job_id
         WHERE j.id = ?1 AND j.attempts = ?2 AND j.state = 'leased' AND j.leased_until > ?3",
            params![lease.id, lease.attempt, now],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let Some((id, on_prem, mut pinned_upstream)) = stage else {
        return Ok(());
    };
    if id != namespace.id() {
        return Err(io::Error::other("embedding provider namespace changed").into());
    }
    let mut vectors = Vec::new();
    for result in results {
        let item = result.item;
        let kind = match item.key.scope {
            ItemScope::Amem => "amem",
            ItemScope::Vmem => "vmem",
        };
        let tier = match item.privacy_tier {
            PrivacyTier::Standard => "standard",
            PrivacyTier::Private => "private",
            PrivacyTier::Pii => "pii",
        };
        // Fenced by both the content revision and the tier captured before the request.
        let eligible = on_prem || item.privacy_tier == PrivacyTier::Standard;
        let status = match (&result.outcome, eligible) {
            (EmbeddingOutcome::Written { .. }, true) => "written",
            (EmbeddingOutcome::SkippedOffPrem, false) => "skipped_off_prem",
            (EmbeddingOutcome::Failed(reason), true) => match reason {
                EmbeddingItemFailure::EmptyInput => "failed_empty_input",
                EmbeddingItemFailure::InputRejected => "failed_input_rejected",
                EmbeddingItemFailure::InvalidVector => "failed_invalid_vector",
            },
            _ => {
                return Err(io::Error::other(
                    "embedding outcome disagrees with privacy eligibility",
                )
                .into());
            }
        };
        let changed = tx.execute(
            "INSERT INTO embedding_outcomes
             SELECT ?1, kind, scope_id, item_id, content_sha256, ?2 FROM embedding_source
             WHERE kind = ?3 AND scope_id = ?4 AND item_id = ?5 AND content_sha256 = ?6 AND privacy_tier = ?7
             ON CONFLICT(namespace_id, kind, scope_id, item_id) DO UPDATE SET
               content_sha256 = excluded.content_sha256, status = excluded.status",
            params![id, status, kind, item.key.scope_id, item.key.item_id, item.content_sha256, tier],
        )?;
        if changed == 0 {
            continue;
        }
        match &result.outcome {
            EmbeddingOutcome::Written {
                values,
                upstream_model,
            } => {
                let expected = pinned_upstream.get_or_insert_with(|| (*upstream_model).to_owned());
                if expected.as_str() != *upstream_model {
                    return Err(EmbeddingStageError::UpstreamModelChanged.into());
                }
                vectors.push(ItemVector {
                    key: &item.key,
                    expected_sha256: &item.content_sha256,
                    values,
                });
            }
            EmbeddingOutcome::SkippedOffPrem | EmbeddingOutcome::Failed(_) => {
                tx.execute(
                    "DELETE FROM item_vectors WHERE namespace_id = ?1 AND kind = ?2 AND scope_id = ?3 AND item_id = ?4",
                    params![id, kind, item.key.scope_id, item.key.item_id],
                )?;
            }
        }
    }
    HybridIndex::put_vectors_in_transaction(&tx, namespace, &vectors)?;
    tx.execute(
        "UPDATE embedding_stages SET upstream_model = ?2 WHERE namespace_id = ?1",
        params![id, pinned_upstream],
    )?;

    let remaining = has_uncovered(&tx, &id, on_prem)?;
    tx.execute(
        "UPDATE jobs SET state = ?2, available_at = ?3, leased_until = NULL, error_class = NULL,
             max_attempts = attempts + 3 WHERE id = ?1",
        params![
            lease.id,
            if remaining { "queued" } else { "completed" },
            now
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn has_uncovered(db: &Connection, id: &str, on_prem: bool) -> rusqlite::Result<bool> {
    db.query_row(
        &format!("SELECT EXISTS(SELECT 1 {UNCOVERED})"),
        params![id, on_prem],
        |row| row.get(0),
    )
}

pub(super) fn switch(db: &mut Connection, id: &str) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let on_prem: Option<bool> = tx
        .query_row(
            "SELECT s.on_prem FROM embedding_stages s JOIN jobs j ON j.id = s.job_id
         WHERE s.namespace_id = ?1 AND j.state = 'completed'",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    let Some(on_prem) = on_prem else {
        return Err(io::Error::other("embedding namespace has no completed rebuild").into());
    };
    if has_uncovered(&tx, id, on_prem)? {
        return Err(io::Error::other(
            "embedding namespace coverage is incomplete; rebuild before switching",
        )
        .into());
    }
    tx.execute(
        "INSERT INTO active_embedding_namespace VALUES (1, ?1)
         ON CONFLICT(singleton) DO UPDATE SET namespace_id = excluded.namespace_id",
        [id],
    )?;
    tx.commit()?;
    Ok(())
}

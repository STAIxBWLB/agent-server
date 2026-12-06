use std::io;

use asrv_index::HybridIndex;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    EMBED_BATCH, EmbeddingCandidate, EmbeddingItemFailure, EmbeddingNamespace, EmbeddingOutcome,
    EmbeddingProgress, EmbeddingResult, EmbeddingStage, EmbeddingStageError, EmbeddingSwitchError,
    ItemKey, ItemScope, ItemVector, JobLease, PrivacyTier, Result,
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
    tx.execute(
        "DELETE FROM embedding_outcomes WHERE namespace_id = ?1 AND status GLOB 'failed_*'",
        [&stage.namespace_id],
    )?;
    tx.execute(&format!(
        "INSERT OR IGNORE INTO embedding_pending SELECT ?1, s.kind,
            CASE WHEN s.kind='amem' THEN (SELECT a.id FROM amem_entries a WHERE a.entry_id=s.item_id)
                 ELSE (SELECT n.id FROM vmem_notes n WHERE n.vault_id=s.scope_id AND n.stem=s.item_id) END
         {UNCOVERED}"
    ), params![stage.namespace_id,stage.on_prem])?;
    tx.commit()?;
    Ok(job_id)
}

pub(super) fn load(db: &Connection, job_id: i64) -> Result<Option<EmbeddingStage>> {
    Ok(db
        .query_row(
            "SELECT s.namespace_id, s.provider, s.on_prem, s.upstream_model, n.dimensions
             FROM embedding_stages s LEFT JOIN embedding_namespaces n ON n.id=s.namespace_id
             WHERE s.job_id = ?1",
            [job_id],
            |row| {
                Ok(EmbeddingStage {
                    namespace_id: row.get(0)?,
                    provider: row.get(1)?,
                    on_prem: row.get(2)?,
                    upstream_model: row.get(3)?,
                    dimensions: row
                        .get::<_, Option<i64>>(4)?
                        .and_then(|value| usize::try_from(value).ok()),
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
    let mut statement = db.prepare(
        "SELECT 'amem', n.project_id, n.entry_id, n.content_sha256, n.privacy_tier,
                  CASE WHEN ?2 OR n.privacy_tier='standard' THEN f.body ELSE '' END
         FROM embedding_pending p CROSS JOIN amem_entries n ON n.id=p.source_id
         JOIN fts_items f ON f.rowid=-n.id WHERE p.namespace_id=?1 AND p.kind='amem'
         UNION ALL
         SELECT 'vmem', n.vault_id, n.stem, n.content_sha256, n.privacy_tier,
                  CASE WHEN ?2 OR n.privacy_tier='standard' THEN f.body ELSE '' END
         FROM embedding_pending p CROSS JOIN vmem_notes n ON n.id=p.source_id
         JOIN fts_items f ON f.rowid=n.id WHERE p.namespace_id=?1 AND p.kind='vmem'
         LIMIT ?3",
    )?;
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
) -> Result<crate::JobFinish> {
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
        return Ok(crate::JobFinish::LeaseLost);
    };
    if id != namespace.id() {
        return Err(io::Error::other("embedding provider namespace changed").into());
    }
    // Each result and the remaining-work check use indexed lookups. Full
    // coverage is scanned only when explicitly staging or switching.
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
            (EmbeddingOutcome::Failed { reason, .. }, true) => match reason {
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
        let source_lookup = match item.key.scope {
            ItemScope::Amem => "SELECT id FROM amem_entries
                WHERE entry_id = ?1 AND project_id = ?2 AND content_sha256 = ?3 AND privacy_tier = ?4",
            ItemScope::Vmem => "SELECT id FROM vmem_notes
                WHERE stem = ?1 AND vault_id = ?2 AND content_sha256 = ?3 AND privacy_tier = ?4",
        };
        let current: Option<i64> = tx
            .prepare_cached(source_lookup)?
            .query_row(
                params![
                    item.key.item_id,
                    item.key.scope_id,
                    item.content_sha256,
                    tier
                ],
                |row| row.get(0),
            )
            .optional()?;
        let Some(source_id) = current else {
            continue;
        };
        tx.execute(
            "DELETE FROM embedding_pending WHERE namespace_id=?1 AND kind=?2 AND source_id=?3",
            params![id, kind, source_id],
        )?;
        tx.prepare_cached(
            "INSERT INTO embedding_outcomes VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(namespace_id, kind, scope_id, item_id) DO UPDATE SET
               content_sha256 = excluded.content_sha256, status = excluded.status",
        )?
        .execute(params![
            id,
            kind,
            item.key.scope_id,
            item.key.item_id,
            item.content_sha256,
            status
        ])?;

        let observed_model = match &result.outcome {
            EmbeddingOutcome::Written { upstream_model, .. } => Some(*upstream_model),
            EmbeddingOutcome::Failed { upstream_model, .. } => *upstream_model,
            EmbeddingOutcome::SkippedOffPrem => None,
        };
        if let Some(model) = observed_model {
            let expected = pinned_upstream.get_or_insert_with(|| model.to_owned());
            if expected.as_str() != model {
                return Err(EmbeddingStageError::UpstreamModelChanged.into());
            }
        }
        match &result.outcome {
            EmbeddingOutcome::Written { values, .. } => {
                vectors.push(ItemVector {
                    key: &item.key,
                    expected_sha256: &item.content_sha256,
                    values,
                });
            }
            EmbeddingOutcome::SkippedOffPrem | EmbeddingOutcome::Failed { .. } => {
                tx.execute(
                    "DELETE FROM item_vectors WHERE namespace_id = ?1 AND kind = ?2 AND scope_id = ?3 AND item_id = ?4",
                    params![id, kind, item.key.scope_id, item.key.item_id],
                )?;
            }
        }
    }
    HybridIndex::put_vectors_in_transaction(&tx, namespace, &vectors)?;
    for vector in vectors
        .iter()
        .filter(|vector| vector.key.scope == ItemScope::Vmem)
    {
        tx.execute(
            "INSERT OR REPLACE INTO vector_deltas(namespace_id,vault_id,stem,content_sha256,created_at,upstream_model)
                     VALUES (?1,?2,?3,?4,?5,?6)",
            params![
                id,
                vector.key.scope_id,
                vector.key.item_id,
                vector.expected_sha256,
                now,
                pinned_upstream
            ],
        )?;
    }
    tx.execute(
        "UPDATE embedding_stages SET upstream_model = ?2 WHERE namespace_id = ?1",
        params![id, pinned_upstream],
    )?;

    let remaining: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM embedding_pending WHERE namespace_id=?1)",
        [&id],
        |row| row.get(0),
    )?;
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
    Ok(if remaining {
        crate::JobFinish::Requeued
    } else {
        crate::JobFinish::Completed
    })
}

fn has_uncovered(db: &Connection, id: &str, on_prem: bool) -> rusqlite::Result<bool> {
    db.query_row(
        &format!("SELECT EXISTS(SELECT 1 {UNCOVERED})"),
        params![id, on_prem],
        |row| row.get(0),
    )
}

pub(super) fn progress(db: &Connection, id: &str) -> Result<EmbeddingProgress> {
    // Only administrative commands request the rollup. Every source lookup here
    // joins a unique base-table key and avoids reading the FTS body.
    Ok(db.query_row(
        "WITH current AS (
             SELECT o.*, a.privacy_tier FROM embedding_outcomes o JOIN amem_entries a
               ON a.entry_id = o.item_id AND a.project_id = o.scope_id AND a.content_sha256 = o.content_sha256
             WHERE o.namespace_id = ?1 AND o.kind = 'amem'
             UNION ALL
             SELECT o.*, n.privacy_tier FROM embedding_outcomes o JOIN vmem_notes n
               ON n.vault_id = o.scope_id AND n.stem = o.item_id AND n.content_sha256 = o.content_sha256
             WHERE o.namespace_id = ?1 AND o.kind = 'vmem'
         )
         SELECT COUNT(*) FILTER (WHERE (stage.on_prem OR c.privacy_tier = 'standard')
                                        AND c.status = 'written' AND v.namespace_id IS NOT NULL),
                COUNT(*) FILTER (WHERE (stage.on_prem OR c.privacy_tier = 'standard')
                                        AND c.status GLOB 'failed_*'),
                COUNT(*) FILTER (WHERE NOT stage.on_prem AND c.privacy_tier <> 'standard'
                                        AND c.status = 'skipped_off_prem'),
                (SELECT upstream_model FROM embedding_stages WHERE namespace_id = ?1)
         FROM current c JOIN embedding_stages stage ON stage.namespace_id = c.namespace_id
         LEFT JOIN item_vectors v ON v.namespace_id = c.namespace_id AND v.kind = c.kind
            AND v.scope_id = c.scope_id AND v.item_id = c.item_id AND v.content_sha256 = c.content_sha256",
        [id],
        |row| Ok(EmbeddingProgress {
            written: row.get::<_, i64>(0)? as u64,
            failed: row.get::<_, i64>(1)? as u64,
            skipped: row.get::<_, i64>(2)? as u64,
            upstream_model: row.get(3)?,
        }),
    )?)
}

pub(super) fn switch(db: &mut Connection, id: &str) -> Result<EmbeddingProgress> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let progress = progress(&tx, id)?;
    let job: Option<(bool, String, Option<String>)> = tx
        .query_row(
            "SELECT s.on_prem, j.state, j.error_class FROM embedding_stages s
         JOIN jobs j ON j.id = s.job_id WHERE s.namespace_id = ?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let rebuild = "Run asrv index rebuild --provider NAME, then try the switch again.";
    let repair = "Check the provider configuration and model output. If the upstream model ID changed, choose a new version, then run asrv index rebuild --provider NAME.";
    let refusal = match job.as_ref() {
        None => Some(("embedding namespace has no queued rebuild".into(), rebuild)),
        Some((_, state, class)) if state == "dead_letter" => Some((
            format!(
                "embedding rebuild failed with error class {}",
                class.as_deref().unwrap_or("unknown")
            ),
            repair,
        )),
        Some((_, state, _)) if state != "completed" => Some((
            "embedding namespace has no completed rebuild".into(),
            "Wait for the rebuild to complete, then try the switch again.",
        )),
        Some((on_prem, _, _)) if has_uncovered(&tx, id, *on_prem)? => {
            Some(("embedding namespace coverage is incomplete".into(), rebuild))
        }
        Some(_) if progress.written == 0 => Some((
            "embedding namespace has no current written vectors".into(),
            repair,
        )),
        Some(_) => None,
    };
    if let Some((reason, next)) = refusal {
        return Err(EmbeddingSwitchError {
            reason,
            next,
            progress,
        }
        .into());
    }
    tx.execute(
        "INSERT INTO active_embedding_namespace VALUES (1, ?1)
         ON CONFLICT(singleton) DO UPDATE SET namespace_id = excluded.namespace_id",
        [id],
    )?;
    tx.commit()?;
    Ok(progress)
}

pub(super) fn coverage(db: &Connection) -> Result<Vec<crate::NamespaceCoverage>> {
    let stages = db
        .prepare(
            "SELECT s.namespace_id, s.provider, s.on_prem, j.state,
                    EXISTS(SELECT 1 FROM active_embedding_namespace a WHERE a.namespace_id = s.namespace_id)
             FROM embedding_stages s JOIN jobs j ON j.id = s.job_id ORDER BY s.namespace_id",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, bool>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, bool>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    stages
        .into_iter()
        .map(|(namespace_id, provider, on_prem, job_state, active)| {
            let remaining: i64 = db.query_row(
                &format!("SELECT COUNT(*) {UNCOVERED}"),
                params![namespace_id, on_prem],
                |row| row.get(0),
            )?;
            Ok(crate::NamespaceCoverage {
                progress: progress(db, &namespace_id)?,
                remaining: u64::try_from(remaining)?,
                namespace_id,
                provider,
                on_prem,
                active,
                job_state,
            })
        })
        .collect()
}

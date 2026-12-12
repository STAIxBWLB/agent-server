use asrv_index::{EmbeddingNamespace, HybridIndex, ItemScope, PrivacyTier, SearchFilter};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::{AMEM_HYGIENE, HygieneEntry, HygienePair, HygieneScan, JobLease, NewProposal, Result};

use super::vmem_enrichment::{ATTEMPTS_PER_ROUND, DEAD_JOB_COOLDOWN_SECONDS};

pub(super) const SCHEMA: &str = "
ALTER TABLE amem_entries ADD COLUMN authored_at TEXT;
CREATE TABLE amem_hygiene_jobs (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    recipe TEXT NOT NULL,
    namespace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    left_id TEXT NOT NULL REFERENCES amem_entries(entry_id),
    right_id TEXT NOT NULL REFERENCES amem_entries(entry_id),
    left_sha TEXT NOT NULL,
    right_sha TEXT NOT NULL,
    left_tier TEXT NOT NULL,
    right_tier TEXT NOT NULL
) STRICT;
CREATE INDEX hygiene_left ON amem_hygiene_jobs(left_id);
CREATE INDEX hygiene_right ON amem_hygiene_jobs(right_id);
CREATE TRIGGER delete_amem_hygiene BEFORE DELETE ON amem_entries BEGIN
    DELETE FROM llm_usage_log WHERE job_id IN
        (SELECT job_id FROM amem_hygiene_jobs WHERE left_id=OLD.entry_id OR right_id=OLD.entry_id);
    DELETE FROM jobs WHERE id IN
        (SELECT job_id FROM amem_hygiene_jobs WHERE left_id=OLD.entry_id OR right_id=OLD.entry_id);
END;
";

/// Authored amem `kind` and `task`, filled on insert and by backfill.
pub(super) const KIND_TASK_SCHEMA: &str = "
ALTER TABLE amem_entries ADD COLUMN kind TEXT;
ALTER TABLE amem_entries ADD COLUMN task TEXT;
";

const NEIGHBOURS: usize = 8;
const MIN_SIMILARITY: f64 = 0.90;

#[derive(PartialEq)]
struct Binding {
    id: String,
    sha: String,
    tier: String,
    authored_at: Option<String>,
}

fn binding(db: &Connection, project: &str, entry: &str) -> Result<Option<Binding>> {
    Ok(db
        .query_row(
            "SELECT entry_id,content_sha256,privacy_tier,authored_at
         FROM amem_entries WHERE project_id=?1 AND entry_id=?2",
            params![project, entry],
            |row| {
                Ok(Binding {
                    id: row.get(0)?,
                    sha: row.get(1)?,
                    tier: row.get(2)?,
                    authored_at: row.get(3)?,
                })
            },
        )
        .optional()?)
}

fn backlog(db: &Connection) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM jobs WHERE kind=?1 AND state IN ('queued','leased','failed'))",
        [AMEM_HYGIENE],
        |row| row.get(0),
    )?)
}

struct Anchor {
    row: i64,
    project: String,
    entry: String,
    model: String,
    version: String,
    dimensions: u32,
    vector: Vec<u8>,
}

pub(super) fn scan(db: &mut Connection, recipe: &str, after: i64, now: i64) -> Result<HygieneScan> {
    if backlog(db)? {
        return Ok(HygieneScan {
            next_after: after,
            skipped_missing_time: 0,
        });
    }
    let anchor = db
        .query_row(
            "SELECT a.id,a.project_id,a.entry_id,n.model,n.version,n.dimensions,v.vector
         FROM amem_entries a
         JOIN active_embedding_namespace active
         JOIN embedding_namespaces n ON n.id=active.namespace_id
         JOIN item_vectors v ON v.namespace_id=n.id AND v.kind='amem' AND v.scope_id=a.project_id
            AND v.item_id=a.entry_id AND v.content_sha256=a.content_sha256
         WHERE a.id>?1 ORDER BY a.id LIMIT 1",
            [after],
            |r| {
                Ok(Anchor {
                    row: r.get(0)?,
                    project: r.get(1)?,
                    entry: r.get(2)?,
                    model: r.get(3)?,
                    version: r.get(4)?,
                    dimensions: r.get(5)?,
                    vector: r.get(6)?,
                })
            },
        )
        .optional()?;
    let Some(anchor) = anchor else {
        return Ok(HygieneScan::default());
    };
    let mut scan = HygieneScan {
        next_after: anchor.row,
        skipped_missing_time: 0,
    };
    let Some(source) = binding(db, &anchor.project, &anchor.entry)? else {
        return Ok(scan);
    };
    let ns = EmbeddingNamespace {
        model: &anchor.model,
        version: &anchor.version,
        dimensions: anchor.dimensions as usize,
    };
    let vector: Vec<_> = anchor
        .vector
        .as_chunks::<4>()
        .0
        .iter()
        .map(|bytes| f32::from_le_bytes(*bytes))
        .collect();
    let neighbours = HybridIndex::new(db).search_vector(
        &ns,
        &vector,
        SearchFilter {
            scope: Some(ItemScope::Amem),
            project_id: Some(&anchor.project),
            vault_id: None,
        },
        NEIGHBOURS + 1,
    )?;
    let candidates = neighbours
        .into_iter()
        .filter(|hit| hit.key.item_id != anchor.entry && hit.score >= MIN_SIMILARITY);
    let namespace = ns.id();
    let mut eligible = Vec::new();
    for hit in candidates.take(NEIGHBOURS) {
        let Some(other) = binding(db, &anchor.project, &hit.key.item_id)? else {
            continue;
        };
        if other.sha != hit.content_sha256 {
            continue;
        }
        let usable_time = |entry: &Binding| {
            entry
                .authored_at
                .as_deref()
                .is_some_and(|at| OffsetDateTime::parse(at, &Rfc3339).is_ok())
        };
        if !usable_time(&source) || !usable_time(&other) {
            scan.skipped_missing_time += 1;
        } else {
            eligible.push(other);
        }
    }
    if eligible.is_empty() {
        return Ok(scan);
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if backlog(&tx)? {
        return Ok(HygieneScan {
            next_after: after,
            skipped_missing_time: 0,
        });
    }
    if !active(&tx, &namespace)?
        || binding(&tx, &anchor.project, &source.id)?.as_ref() != Some(&source)
    {
        return Ok(scan);
    }
    for other in eligible {
        if binding(&tx, &anchor.project, &other.id)?.as_ref() != Some(&other) {
            continue;
        }
        let (a, b) = if source.id < other.id {
            (&source, &other)
        } else {
            (&other, &source)
        };
        let key = serde_json::to_string(&(
            AMEM_HYGIENE,
            recipe,
            &namespace,
            &anchor.project,
            (&a.id, &a.sha, &a.tier),
            (&b.id, &b.sha, &b.tier),
        ))?;
        let job: Option<i64> = tx
            .query_row(
                "INSERT INTO jobs(dedupe_key,kind,state,available_at,max_attempts)
             VALUES (?1,?2,'queued',?3,?4)
             ON CONFLICT(dedupe_key) DO UPDATE SET
                 state='queued', available_at=excluded.available_at,
                 max_attempts=min(jobs.attempts+excluded.max_attempts,?7),
                 error_class=NULL, enrichment_error_class=NULL
             WHERE jobs.state='dead_letter' AND jobs.available_at<=?5 AND jobs.attempts<?6
               AND ((jobs.enrichment_error_class IS NULL AND jobs.error_class IN ('transient','lease_expired'))
                 OR jobs.enrichment_error_class='enrichment_auth')
             RETURNING id",
                params![key, AMEM_HYGIENE, now, ATTEMPTS_PER_ROUND,
                    now.saturating_sub(DEAD_JOB_COOLDOWN_SECONDS), crate::MAX_TOTAL_ATTEMPTS, crate::MAX_TOTAL_ATTEMPTS],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(id) = job {
            tx.execute(
                "INSERT INTO amem_hygiene_jobs VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)
                 ON CONFLICT(job_id) DO NOTHING",
                params![
                    id,
                    recipe,
                    namespace,
                    anchor.project,
                    a.id,
                    b.id,
                    a.sha,
                    b.sha,
                    a.tier,
                    b.tier
                ],
            )?;
            // Revisit this anchor to drain its remaining neighbors before moving on.
            scan.next_after = after;
            scan.skipped_missing_time = 0;
            break;
        }
    }
    tx.commit()?;
    Ok(scan)
}

fn active(db: &Connection, namespace: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM active_embedding_namespace WHERE namespace_id=?1)",
        [namespace],
        |r| r.get(0),
    )?)
}

pub(super) fn input(db: &Connection, lease: &JobLease, now: i64) -> Result<Option<HygienePair>> {
    struct EntryRow {
        id: String,
        sha: String,
        authored_at: String,
        tier: String,
        body: String,
    }

    impl EntryRow {
        fn read(row: &rusqlite::Row<'_>, offset: usize) -> rusqlite::Result<Self> {
            Ok(Self {
                id: row.get(offset)?,
                sha: row.get(offset + 1)?,
                authored_at: row.get(offset + 2)?,
                tier: row.get(offset + 3)?,
                body: row.get(offset + 4)?,
            })
        }

        fn into_entry(self) -> Result<HygieneEntry> {
            let tier = match self.tier.as_str() {
                "standard" => PrivacyTier::Standard,
                "private" => PrivacyTier::Private,
                "pii" => PrivacyTier::Pii,
                _ => return Err("invalid amem privacy tier".into()),
            };
            Ok(HygieneEntry {
                id: self.id,
                sha: self.sha,
                authored_at: self.authored_at,
                tier,
                body: self.body,
            })
        }
    }
    struct PairRow {
        recipe: String,
        project: String,
        entries: [EntryRow; 2],
    }
    let row = db.query_row(
        "SELECT h.recipe,h.project_id,a.entry_id,a.content_sha256,a.authored_at,a.privacy_tier,fa.body,
                 b.entry_id,b.content_sha256,b.authored_at,b.privacy_tier,fb.body
         FROM jobs j JOIN amem_hygiene_jobs h ON h.job_id=j.id
         JOIN active_embedding_namespace active ON active.namespace_id=h.namespace_id
         JOIN amem_entries a ON a.entry_id=h.left_id AND a.project_id=h.project_id
           AND a.content_sha256=h.left_sha AND a.privacy_tier=h.left_tier
         JOIN amem_entries b ON b.entry_id=h.right_id AND b.project_id=h.project_id
           AND b.content_sha256=h.right_sha AND b.privacy_tier=h.right_tier
         JOIN fts_items fa ON fa.rowid=-a.id AND fa.content_sha256=a.content_sha256
         JOIN fts_items fb ON fb.rowid=-b.id AND fb.content_sha256=b.content_sha256
         WHERE j.id=?1 AND j.attempts=?2 AND j.state='leased' AND j.leased_until>?3
             AND a.authored_at IS NOT NULL AND b.authored_at IS NOT NULL",
        params![lease.id,lease.attempt,now],
        |r| Ok(PairRow {recipe:r.get(0)?, project:r.get(1)?, entries:[EntryRow::read(r,2)?, EntryRow::read(r,7)?]}),
    ).optional()?;
    row.map(|row| {
        let [a, b] = row.entries;
        Ok(HygienePair {
            recipe: row.recipe,
            project: row.project,
            entries: [a.into_entry()?, b.into_entry()?],
        })
    })
    .transpose()
}

pub(super) fn finish(
    db: &mut Connection,
    lease: &JobLease,
    drafts: &[NewProposal],
    now: i64,
) -> Result<crate::JobFinish> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    if let Some(pair) = input(&tx, lease, now)? {
        for draft in drafts {
            if draft.target != crate::ProposalTarget::Amem
                || draft.scope != pair.project
                || draft.source_refs.len() != 2
                || !pair.entries.iter().all(|entry| {
                    draft
                        .source_refs
                        .iter()
                        .any(|s| s.id == entry.id && s.sha256 == entry.sha)
                })
            {
                return Err(crate::ProposalError::Invalid.into());
            }
            super::proposals::insert_in_transaction(&tx, draft)?;
        }
    }
    let completed = tx.execute(
        "UPDATE jobs SET state='completed', leased_until=NULL, error_class=NULL, enrichment_error_class=NULL
         WHERE id=?1 AND attempts=?2 AND state='leased' AND leased_until>?3 AND kind=?4",
        params![lease.id,lease.attempt,now,AMEM_HYGIENE],
    )? == 1;
    tx.commit()?;
    Ok(if completed {
        crate::JobFinish::Completed
    } else {
        crate::JobFinish::LeaseLost
    })
}

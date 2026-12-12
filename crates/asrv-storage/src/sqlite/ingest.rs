use asrv_index::{HybridIndex, IndexError, IndexItem};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};

use super::index_maintenance;

use crate::{
    IngestCursor, IngestReport, IngestRevisionConflict, ItemKey, ItemScope, Result, SearchDetails,
    VectorDelta, VmemIngest,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE vmem_bundle_fingerprints (
    machine_id TEXT NOT NULL, vault_id TEXT NOT NULL,
    fingerprint BLOB NOT NULL CHECK (length(fingerprint)=32),
    PRIMARY KEY(machine_id, vault_id)
) STRICT;
CREATE TABLE vmem_tombstones (
    vault_id TEXT NOT NULL, stem TEXT NOT NULL, revision BLOB NOT NULL,
    PRIMARY KEY(vault_id, stem)
) STRICT;
CREATE TABLE embedding_pending (
    namespace_id TEXT NOT NULL REFERENCES embedding_stages(namespace_id),
    kind TEXT NOT NULL CHECK (kind IN ('amem', 'vmem')),
    source_id INTEGER NOT NULL,
    PRIMARY KEY(namespace_id, kind, source_id)
) STRICT;
CREATE TABLE vector_deltas (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    namespace_id TEXT NOT NULL, vault_id TEXT NOT NULL, stem TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    UNIQUE(namespace_id, vault_id, stem)
) STRICT;
CREATE INDEX vector_deltas_scope ON vector_deltas(namespace_id, vault_id, sequence);
INSERT INTO vector_deltas(namespace_id, vault_id, stem, content_sha256)
SELECT namespace_id, scope_id, item_id, content_sha256 FROM item_vectors WHERE kind = 'vmem';
INSERT INTO embedding_pending
SELECT s.namespace_id, 'amem', a.id FROM embedding_stages s
JOIN jobs j ON j.id=s.job_id CROSS JOIN amem_entries a WHERE j.state IN ('queued','leased','failed')
UNION ALL
SELECT s.namespace_id, 'vmem', v.id FROM embedding_stages s
JOIN jobs j ON j.id=s.job_id CROSS JOIN vmem_notes v WHERE j.state IN ('queued','leased','failed');
";

pub(super) fn ingest_amem(
    db: &mut Connection,
    items: &[IndexItem<'_>],
    notes: &[crate::AmemNote<'_>],
    now: i64,
) -> Result<IngestReport> {
    if !notes.is_empty() && notes.len() != items.len() {
        return Err(IndexError::Invalid("authored timestamps do not align with amem items").into());
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut report = IngestReport::default();
    for (index, item) in items.iter().enumerate() {
        let note = notes.get(index);
        let authored_at = note.map(|note| note.authored_at);
        let kind = note.and_then(|note| note.kind);
        let task = note.and_then(|note| note.task);
        if item.key.scope != ItemScope::Amem {
            return Err(IndexError::Invalid("expected an amem item").into());
        }
        if index_maintenance::was_purged(
            &tx,
            "amem",
            &item.key.scope_id,
            &item.key.item_id,
            item.content_sha256,
        )? {
            report.blocked_purged += 1;
            continue;
        }
        let tier = match item.privacy_tier {
            asrv_index::PrivacyTier::Standard => "standard",
            asrv_index::PrivacyTier::Private => "private",
            asrv_index::PrivacyTier::Pii => "pii",
        };
        let existing: Option<(bool, String)> = tx
            .query_row(
                "SELECT machine_id=?2 AND session_id=?3 AND project_id=?4
                    AND content_sha256=?5, privacy_tier
                 FROM amem_entries WHERE entry_id=?1",
                params![
                    item.key.item_id,
                    item.machine_id,
                    item.session_id.unwrap_or_default(),
                    item.key.scope_id,
                    item.content_sha256,
                ],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        match existing.as_ref() {
            Some((true, previous)) if previous == tier => {
                if note.is_some() {
                    tx.execute(
                        "UPDATE amem_entries SET authored_at=coalesce(authored_at,?2),
                             kind=coalesce(kind,?3), task=coalesce(task,?4) WHERE entry_id=?1",
                        params![item.key.item_id, authored_at, kind, task],
                    )?;
                }
                report.deduped += 1;
                continue;
            }
            Some((true, previous))
                if matches!(
                    (previous.as_str(), tier),
                    ("standard", "private" | "pii") | ("private", "pii")
                ) =>
            {
                tx.execute(
                    "UPDATE amem_entries SET privacy_tier=?2, authored_at=coalesce(authored_at,?3),
                         kind=coalesce(kind,?4), task=coalesce(task,?5) WHERE entry_id=?1",
                    params![item.key.item_id, tier, authored_at, kind, task],
                )?;
                invalidate_embeddings(&tx, "amem", &item.key.scope_id, &item.key.item_id)?;
            }
            Some(_) => return Err(IndexError::Conflict(item.key.clone()).into()),
            None => {
                HybridIndex::upsert_items_in_transaction(&tx, std::slice::from_ref(item))?;
                let seq = index_maintenance::advance(&tx)?;
                tx.execute(
                    "UPDATE amem_entries SET inserted_at_seq=?2, authored_at=?3, kind=?4, task=?5
                     WHERE entry_id=?1",
                    params![item.key.item_id, seq, authored_at, kind, task],
                )?;
            }
        }
        tx.execute(
            "INSERT INTO machines VALUES (?1, ?2) ON CONFLICT(machine_id) DO UPDATE SET
             last_seen_at=max(last_seen_at, excluded.last_seen_at)",
            params![item.machine_id, now],
        )?;
        report.queued_embeddings += tx.execute(
            "INSERT OR IGNORE INTO embedding_pending
             SELECT stage.namespace_id, 'amem', note.id FROM amem_entries note
             JOIN embedding_stages stage JOIN jobs job ON job.id=stage.job_id
             LEFT JOIN active_embedding_namespace active ON active.namespace_id=stage.namespace_id
             WHERE note.entry_id=?1
               AND (active.singleton IS NOT NULL OR job.state IN ('queued','leased','failed'))",
            [&item.key.item_id],
        )?;
        report.uploaded += 1;
    }
    if report.uploaded > 0 {
        wake_embedding_jobs(&tx, now)?;
    }
    tx.commit()?;
    Ok(report)
}

pub(super) fn invalidate_embeddings(
    tx: &Transaction<'_>,
    kind: &str,
    scope_id: &str,
    item_id: &str,
) -> Result<()> {
    for table in ["item_vectors", "embedding_outcomes"] {
        tx.execute(
            &format!("DELETE FROM {table} WHERE kind=?1 AND scope_id=?2 AND item_id=?3"),
            params![kind, scope_id, item_id],
        )?;
    }
    Ok(())
}

fn wake_embedding_jobs(tx: &Transaction<'_>, now: i64) -> Result<()> {
    tx.execute(
        "UPDATE jobs SET state='queued', max_attempts=attempts+3, error_class=NULL, available_at=?1
         WHERE state IN ('completed','dead_letter') AND id IN (
           SELECT s.job_id FROM embedding_stages s
           WHERE EXISTS(SELECT 1 FROM embedding_pending p WHERE p.namespace_id=s.namespace_id)
         )",
        [now],
    )?;
    Ok(())
}

pub(super) fn ingest(db: &mut Connection, batch: VmemIngest<'_>, now: i64) -> Result<IngestReport> {
    if batch.items.iter().any(|item| {
        item.key.scope != ItemScope::Vmem
            || item.key.scope_id != batch.vault_id
            || item.machine_id != batch.machine_id
    }) {
        return Err(asrv_index::IndexError::Invalid(
            "snapshot attribution does not match the vault bundle",
        )
        .into());
    }
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    super::vault::claim_for_push(&tx, batch.vault_id, batch.machine_id)?;
    let mut report = IngestReport::default();
    let position = batch.revision.to_be_bytes();
    let previous: Option<Vec<u8>> = tx
        .query_row(
            "SELECT position FROM cursors WHERE machine_id=?1 AND stream='vmem' AND scope_id=?2",
            params![batch.machine_id, batch.vault_id],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(old) = previous {
        if old.as_slice() > position.as_slice() {
            return Err(IngestRevisionConflict.into());
        }
        if old.as_slice() == position.as_slice() {
            let fingerprint: Option<Vec<u8>> = tx.query_row(
                "SELECT fingerprint FROM vmem_bundle_fingerprints WHERE machine_id=?1 AND vault_id=?2",
                params![batch.machine_id, batch.vault_id], |row| row.get(0),
            ).optional()?;
            if fingerprint.is_some_and(|saved| saved != batch.fingerprint) {
                return Err(IngestRevisionConflict.into());
            }
            report.deduped = batch.items.len();
            return Ok(report);
        }
    }
    tx.execute(
        "INSERT INTO machines VALUES (?1, ?2) ON CONFLICT(machine_id) DO UPDATE SET
         last_seen_at=max(last_seen_at, excluded.last_seen_at)",
        params![batch.machine_id, now],
    )?;
    for item in batch.items {
        if index_maintenance::was_purged(
            &tx,
            "vmem",
            batch.vault_id,
            &item.key.item_id,
            item.content_sha256,
        )? {
            report.blocked_purged += 1;
            continue;
        }
        let existing: Option<(String, String)> = tx
            .query_row(
                "SELECT content_sha256, privacy_tier FROM vmem_notes WHERE vault_id=?1 AND stem=?2",
                params![batch.vault_id, item.key.item_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let tier = match item.privacy_tier {
            asrv_index::PrivacyTier::Standard => "standard",
            asrv_index::PrivacyTier::Private => "private",
            asrv_index::PrivacyTier::Pii => "pii",
        };
        if existing
            .as_ref()
            .is_some_and(|(hash, old_tier)| hash == item.content_sha256 && old_tier == tier)
        {
            report.deduped += 1;
            continue;
        }
        HybridIndex::upsert_items_in_transaction(&tx, std::slice::from_ref(item))?;
        invalidate_embeddings(&tx, "vmem", batch.vault_id, &item.key.item_id)?;
        tx.execute(
            "DELETE FROM vector_deltas WHERE vault_id=?1 AND stem=?2",
            params![batch.vault_id, item.key.item_id],
        )?;
        let queued = tx.execute(
            "INSERT OR IGNORE INTO embedding_pending
             SELECT stage.namespace_id, 'vmem', note.id FROM vmem_notes note
             JOIN embedding_stages stage JOIN jobs job ON job.id=stage.job_id
             LEFT JOIN active_embedding_namespace active ON active.namespace_id=stage.namespace_id
             WHERE note.vault_id=?1 AND note.stem=?2
               AND (active.singleton IS NOT NULL OR job.state IN ('queued','leased','failed'))",
            params![batch.vault_id, item.key.item_id],
        )?;
        report.queued_embeddings += queued;
        report.uploaded += 1;
    }
    let mut remove = batch.remove.to_vec();
    if let Some(manifest) = batch.manifest {
        let present: std::collections::HashSet<_> = manifest.iter().map(String::as_str).collect();
        let mut candidates = tx.prepare("SELECT stem FROM vmem_notes WHERE vault_id=?1")?;
        let stems = candidates.query_map([batch.vault_id], |row| row.get::<_, String>(0))?;
        for stem in stems {
            let stem = stem?;
            if !present.contains(stem.as_str()) {
                remove.push(stem);
            }
        }
    }
    for stem in remove {
        let id: Option<i64> = tx
            .query_row(
                "SELECT id FROM vmem_notes WHERE vault_id=?1 AND stem=?2",
                params![batch.vault_id, stem],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(id) = id {
            index_maintenance::remove(
                &tx,
                crate::ProposalTarget::Vmem,
                batch.vault_id,
                id,
                &stem,
                None,
            )?;
        }
    }
    if report.uploaded > 0 {
        wake_embedding_jobs(&tx, now)?;
    }
    tx.execute(
        "INSERT INTO cursors VALUES (?1,'vmem',?2,?3)
         ON CONFLICT(machine_id,stream,scope_id) DO UPDATE SET position=excluded.position",
        params![batch.machine_id, batch.vault_id, position.as_slice()],
    )?;
    tx.execute(
        "INSERT OR REPLACE INTO vmem_bundle_fingerprints VALUES (?1,?2,?3)",
        params![
            batch.machine_id,
            batch.vault_id,
            batch.fingerprint.as_slice()
        ],
    )?;
    tx.commit()?;
    Ok(report)
}

pub(super) fn cursors(db: &Connection, machine_id: &str) -> Result<Vec<IngestCursor>> {
    let mut stmt = db.prepare(
        "SELECT stream,scope_id,position FROM cursors WHERE machine_id=?1 ORDER BY stream,scope_id",
    )?;
    let rows = stmt.query_map([machine_id], |row| {
        Ok((row.get(0)?, row.get(1)?, row.get::<_, Vec<u8>>(2)?))
    })?;
    rows.map(|row| {
        let (stream, scope_id, bytes) = row?;
        Ok(IngestCursor {
            stream,
            scope_id,
            revision: u64::from_be_bytes(bytes.as_slice().try_into()?),
        })
    })
    .collect()
}

pub(super) fn details(db: &Connection, key: &ItemKey, hash: &str) -> Result<Option<SearchDetails>> {
    let sql = match key.scope {
        ItemScope::Amem => "SELECT n.machine_id, substr(f.body,1,240) FROM amem_entries n JOIN fts_items f ON f.rowid=-n.id
            WHERE n.project_id=?1 AND n.entry_id=?2 AND n.content_sha256=?3",
        ItemScope::Vmem => "SELECT n.machine_id, substr(f.body,1,240) FROM vmem_notes n JOIN fts_items f ON f.rowid=n.id
            WHERE n.vault_id=?1 AND n.stem=?2 AND n.content_sha256=?3",
    };
    Ok(db
        .query_row(sql, params![key.scope_id, key.item_id, hash], |row| {
            Ok(SearchDetails {
                machine_id: row.get(0)?,
                snippet: row.get(1)?,
            })
        })
        .optional()?)
}

pub(super) fn delta(
    db: &Connection,
    vault: &str,
    namespace: &str,
    since: i64,
    limit: u32,
) -> Result<Vec<VectorDelta>> {
    let mut stmt = db.prepare(
        "SELECT d.sequence,d.stem,d.content_sha256,e.model,e.version,e.dimensions,v.vector,d.created_at,d.upstream_model
         FROM vector_deltas d JOIN item_vectors v ON v.namespace_id=d.namespace_id AND v.kind='vmem'
           AND v.scope_id=d.vault_id AND v.item_id=d.stem AND v.content_sha256=d.content_sha256
         JOIN vmem_notes n ON n.vault_id=d.vault_id AND n.stem=d.stem AND n.content_sha256=d.content_sha256
         JOIN embedding_namespaces e ON e.id=d.namespace_id
         WHERE d.namespace_id=?1 AND d.vault_id=?2 AND d.sequence>?3 ORDER BY d.sequence LIMIT ?4",
    )?;
    let rows = stmt.query_map(params![namespace, vault, since, limit], |row| {
        Ok(VectorDelta {
            cursor: row.get(0)?,
            stem: row.get(1)?,
            expected_sha: row.get(2)?,
            model: row.get(3)?,
            version: row.get(4)?,
            dimensions: row.get(5)?,
            bytes: row.get(6)?,
            created_at: row.get(7)?,
            upstream_model: row.get(8)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
}

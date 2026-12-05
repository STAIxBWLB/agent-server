use std::collections::HashSet;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::{
    AmemReconcile, IndexDelete, ProposalTarget, ReconcileConflict, RescreenReport, Result,
};

pub(super) const SCHEMA: &str = "
ALTER TABLE amem_entries ADD COLUMN inserted_at_seq INTEGER NOT NULL DEFAULT 0;
CREATE TABLE index_sequence (id INTEGER PRIMARY KEY CHECK (id=1), seq INTEGER NOT NULL) STRICT;
INSERT INTO index_sequence VALUES (1,0);
CREATE TABLE amem_reconciliations (
    machine_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    barrier INTEGER NOT NULL,
    finished INTEGER NOT NULL DEFAULT 0 CHECK (finished IN (0,1)),
    PRIMARY KEY(machine_id, project_id)
) STRICT;
CREATE TABLE index_purged_revisions (fingerprint BLOB PRIMARY KEY CHECK (length(fingerprint)=32)) STRICT;
";

pub(super) fn advance(tx: &Transaction<'_>) -> rusqlite::Result<i64> {
    tx.query_row(
        "UPDATE index_sequence SET seq=seq+1 WHERE id=1 RETURNING seq",
        [],
        |row| row.get(0),
    )
}

fn fingerprint(kind: &str, scope: &str, item: &str, sha: &str) -> [u8; 32] {
    let encoded =
        serde_json::to_vec(&(kind, scope, item, sha)).expect("tuple of strings serializes");
    Sha256::digest(encoded).into()
}

pub(super) fn was_purged(
    tx: &Transaction<'_>,
    kind: &str,
    scope: &str,
    item: &str,
    sha: &str,
) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM index_purged_revisions WHERE fingerprint=?1)",
        [fingerprint(kind, scope, item, sha).as_slice()],
        |row| row.get(0),
    )
}

pub(super) fn delete(db: &mut Connection, request: &IndexDelete) -> Result<usize> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let items = match request.target {
        ProposalTarget::Amem => query_rows(
            &tx,
            "SELECT id,entry_id,content_sha256 FROM amem_entries
                  WHERE project_id=?1 AND (?2 IS NULL OR entry_id=?2)",
            params![request.scope, request.item_id],
        )?,
        ProposalTarget::Vmem => query_rows(
            &tx,
            "SELECT id,stem,content_sha256 FROM vmem_notes
                  WHERE vault_id=?1 AND (?2 IS NULL OR stem=?2)",
            params![request.scope, request.item_id],
        )?,
    };
    for (id, item, sha) in &items {
        remove(&tx, request.target, &request.scope, *id, item, Some(sha))?;
    }
    // A previously removed source can still have historical or stale proposals.
    purge_proposals(
        &tx,
        request.target.as_str(),
        &request.scope,
        request.item_id.as_deref(),
    )?;
    if request.target == ProposalTarget::Amem {
        // Prevent a manifest started before an administrative purge from applying afterwards.
        tx.execute(
            "DELETE FROM amem_reconciliations WHERE project_id=?1",
            [&request.scope],
        )?;
    }
    tx.commit()?;
    Ok(items.len())
}

pub(super) fn begin(db: &mut Connection, machine: &str, project: &str) -> Result<i64> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let barrier = advance(&tx)?;
    tx.execute(
        "INSERT INTO amem_reconciliations (machine_id,project_id,barrier) VALUES (?1,?2,?3)
         ON CONFLICT(machine_id,project_id) DO UPDATE SET barrier=excluded.barrier, finished=0",
        params![machine, project, barrier],
    )?;
    tx.commit()?;
    Ok(barrier)
}

pub(super) fn reconcile(db: &mut Connection, manifest: &AmemReconcile) -> Result<usize> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let current: Option<(i64, bool)> = tx.query_row(
        "SELECT barrier,finished FROM amem_reconciliations WHERE machine_id=?1 AND project_id=?2",
        params![manifest.machine_id, manifest.project_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).optional()?;
    match current {
        Some((barrier, true)) if barrier == manifest.barrier => return Ok(0),
        Some((barrier, false)) if barrier == manifest.barrier => {}
        _ => return Err(ReconcileConflict.into()),
    }
    let present: HashSet<_> = manifest.entry_ids.iter().map(String::as_str).collect();
    let screened: HashSet<_> = manifest
        .screened_entry_ids
        .iter()
        .map(String::as_str)
        .collect();
    let items = query_rows(
        &tx,
        "SELECT id,entry_id,content_sha256 FROM amem_entries
              WHERE machine_id=?1 AND project_id=?2 AND inserted_at_seq<?3",
        params![manifest.machine_id, manifest.project_id, manifest.barrier],
    )?;
    let mut removed = 0;
    for (id, item, sha) in items {
        if !present.contains(item.as_str()) {
            remove(
                &tx,
                ProposalTarget::Amem,
                &manifest.project_id,
                id,
                &item,
                (!screened.contains(item.as_str())).then_some(sha.as_str()),
            )?;
            removed += 1;
        }
    }
    tx.execute(
        "UPDATE amem_reconciliations SET finished=1 WHERE machine_id=?1 AND project_id=?2",
        params![manifest.machine_id, manifest.project_id],
    )?;
    tx.commit()?;
    Ok(removed)
}

pub(super) fn rescreen(db: &mut Connection, policy: &ScreenPolicy) -> Result<RescreenReport> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut report = RescreenReport::default();
    for (target, sql) in [
        (ProposalTarget::Amem, "SELECT a.id,a.project_id,a.entry_id,f.body
         FROM amem_entries a JOIN fts_items f ON f.rowid=-a.id WHERE a.id>?1 ORDER BY a.id LIMIT 32"),
        (ProposalTarget::Vmem, "SELECT n.id,n.vault_id,n.stem,f.body
         FROM vmem_notes n JOIN fts_items f ON f.rowid=n.id WHERE n.id>?1 ORDER BY n.id LIMIT 32"),
    ] {
        let mut after = 0;
        loop {
            let batch = {
                let mut statement = tx.prepare_cached(sql)?;
                statement.query_map([after], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?, row.get::<_, String>(3)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            if batch.is_empty() {
                break;
            }
            for (id, scope, item, body) in batch {
                after = id;
                let path = format!("notes/{item}.md");
                let paths: &[&str] = if target == ProposalTarget::Vmem { &[&path] } else { &[] };
                if let ScreenOutcome::Dropped(drops) = screen_item(ScreenItem {
                    text: &[&body, &scope, &item], paths,
                }, policy) {
                    remove(&tx, target, &scope, id, &item, None)?;
                    report.removed += 1;
                    report.drops.secret += drops.secret;
                    report.drops.pii += drops.pii;
                    report.drops.deny_path += drops.deny_path;
                }
            }
        }
    }
    tx.commit()?;
    Ok(report)
}

pub(super) fn remove(
    tx: &Transaction<'_>,
    target: ProposalTarget,
    scope: &str,
    id: i64,
    item: &str,
    tombstone_sha: Option<&str>,
) -> Result<()> {
    let kind = target.as_str();
    if let Some(sha) = tombstone_sha {
        tx.execute(
            "INSERT OR IGNORE INTO index_purged_revisions VALUES (?1)",
            [fingerprint(kind, scope, item, sha).as_slice()],
        )?;
    }
    purge_proposals(tx, kind, scope, Some(item))?;
    super::ingest::invalidate_embeddings(tx, kind, scope, item)?;
    tx.execute(
        "DELETE FROM embedding_pending WHERE kind=?1 AND source_id=?2",
        params![kind, id],
    )?;
    let fts_id = match target {
        ProposalTarget::Amem => {
            tx.execute("DELETE FROM amem_entries WHERE id=?1", [id])?;
            -id
        }
        ProposalTarget::Vmem => {
            tx.execute(
                "DELETE FROM vector_deltas WHERE vault_id=?1 AND stem=?2",
                params![scope, item],
            )?;
            let jobs = {
                let mut statement = tx.prepare(
                    "DELETE FROM vmem_enrichment_jobs
                    WHERE vault_id=?1 AND stem=?2 RETURNING job_id",
                )?;
                statement
                    .query_map(params![scope, item], |row| row.get::<_, i64>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()?
            };
            for job in jobs {
                tx.execute("DELETE FROM llm_usage_log WHERE job_id=?1", [job])?;
                tx.execute("DELETE FROM jobs WHERE id=?1", [job])?;
            }
            tx.execute("DELETE FROM vmem_notes WHERE id=?1", [id])?;
            id
        }
    };
    tx.execute("DELETE FROM fts_items WHERE rowid=?1", [fts_id])?;
    Ok(())
}

fn purge_proposals(
    tx: &Transaction<'_>,
    kind: &str,
    scope: &str,
    item: Option<&str>,
) -> Result<()> {
    let ids = {
        let mut statement = tx.prepare(
            "SELECT p.id FROM proposals p WHERE p.target=?1 AND p.scope_id=?2 AND
             (?3 IS NULL OR EXISTS(SELECT 1 FROM proposal_sources s WHERE s.proposal_id=p.id AND s.source_id=?3))",
        )?;
        statement
            .query_map(params![kind, scope, item], |row| row.get::<_, i64>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?
    };
    for id in ids {
        tx.execute("DELETE FROM proposal_sources WHERE proposal_id=?1", [id])?;
        tx.execute("DELETE FROM proposals WHERE id=?1", [id])?;
    }
    Ok(())
}

type Indexed = (i64, String, String);

fn query_rows(db: &Connection, sql: &str, params: impl rusqlite::Params) -> Result<Vec<Indexed>> {
    let mut statement = db.prepare(sql)?;
    let result = statement
        .query_map(params, |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IndexItem, ItemKey, ItemScope, PrivacyTier, SqliteStorageBackend, StorageBackend};
    use asrv_index::SearchFilter;

    fn ingest(storage: &SqliteStorageBackend, project: &str, id: &str, machine: &str) {
        let key = ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: id.into(),
        };
        storage
            .ingest_amem(
                &[IndexItem {
                    key: &key,
                    machine_id: machine,
                    session_id: Some("session"),
                    content_sha256: &"a".repeat(64),
                    body: "searchable",
                    privacy_tier: PrivacyTier::Private,
                }],
                100,
            )
            .unwrap();
    }

    #[test]
    fn amem_reconciliation_fences_stale_manifests_and_only_withdraws_the_selected_slice() {
        let dir = tempfile::tempdir().unwrap();
        let storage = SqliteStorageBackend::open(dir.path()).unwrap();
        ingest(&storage, "project", "old", "local");
        ingest(&storage, "project", "retain", "local");
        ingest(&storage, "project", "screened", "local");
        ingest(&storage, "project", "other-machine", "remote");
        ingest(&storage, "other", "other-project", "local");
        let scope = crate::LineageScope::parse("project:project").unwrap();
        let node = |reference: &str| crate::LineageNode {
            reference: reference.into(),
            scope: scope.clone(),
        };
        for id in ["mem:old", "mem:screened", "mem:retain"] {
            storage
                .upsert_lineage_edge(&crate::LineageEdge {
                    from: node("review:fixture"),
                    to: node(id),
                })
                .unwrap();
        }
        let stale = storage.begin_amem_reconcile("local", "project").unwrap();
        let barrier = storage.begin_amem_reconcile("local", "project").unwrap();
        ingest(&storage, "project", "newer-upload", "local");
        let mut manifest = AmemReconcile {
            machine_id: "local".into(),
            project_id: "project".into(),
            barrier: stale,
            entry_ids: vec!["retain".into()],
            screened_entry_ids: vec![
                "screened".into(),
                "other-machine".into(),
                "other-project".into(),
            ],
        };
        assert!(
            storage
                .reconcile_amem(&manifest)
                .unwrap_err()
                .is::<ReconcileConflict>()
        );
        manifest.barrier = barrier;
        assert_eq!(storage.reconcile_amem(&manifest).unwrap(), 2);
        assert_eq!(storage.reconcile_amem(&manifest).unwrap(), 0);
        let crate::LineageLookup::Found(graph) =
            storage.lineage("review:fixture", &[], &[]).unwrap()
        else {
            panic!("review node missing");
        };
        assert_eq!(graph.nodes, [node("review:fixture"), node("mem:retain")]);
        assert_eq!(graph.edges.len(), 1);
        for id in ["mem:old", "mem:screened"] {
            assert!(matches!(
                storage.lineage(id, &[], &[]).unwrap(),
                crate::LineageLookup::Missing
            ));
        }
        let filter = SearchFilter::default();
        let remaining = storage.lexical_search("searchable", filter, 10).unwrap();
        assert!(
            !remaining
                .iter()
                .any(|hit| matches!(hit.key.item_id.as_str(), "old" | "screened"))
        );
        ingest(&storage, "project", "screened", "local");
        ingest(&storage, "project", "old", "local");
        let mut ids: Vec<_> = storage
            .lexical_search("searchable", SearchFilter::default(), 10)
            .unwrap()
            .into_iter()
            .map(|hit| hit.key.item_id)
            .collect();
        ids.sort();
        assert_eq!(
            ids,
            [
                "newer-upload",
                "other-machine",
                "other-project",
                "retain",
                "screened"
            ]
        );
    }
}

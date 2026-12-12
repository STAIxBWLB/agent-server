use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use sha2::{Digest, Sha256};

use super::*;

pub(super) fn fingerprint(kind: &str, scope: &str, item: &str, sha: &str) -> [u8; 32] {
    let encoded = serde_json::to_vec(&(kind, scope, item, sha)).expect("serializable attribution");
    Sha256::digest(encoded).into()
}

pub(super) fn delete(tx: &mut Transaction<'_>, request: &IndexDelete) -> Result<usize> {
    let kind = request.target.as_str();
    let rows = tx.query(
        "SELECT id,item_id,content_sha256 FROM items WHERE kind=$1 AND scope_id=$2 AND ($3::text IS NULL OR item_id=$3)",
        &[&kind,&request.scope,&request.item_id],
    )?;
    for row in &rows {
        tombstone(tx, kind, &request.scope, row.get(1), row.get(2))?;
        remove(tx, row.get(0))?;
    }
    tx.execute(
        "DELETE FROM proposals p WHERE p.target=$1 AND p.scope_id=$2
         AND ($3::text IS NULL OR EXISTS (SELECT 1 FROM proposal_sources s WHERE s.proposal_id=p.id AND s.source_id=$3))",
        &[&kind,&request.scope,&request.item_id],
    )?;
    if request.target == ProposalTarget::Amem {
        super::skill_candidates::purge_amem_sources(
            tx,
            &request.scope,
            request.item_id.as_deref(),
        )?;
        tx.execute(
            "DELETE FROM reconciliations WHERE project_id=$1",
            &[&request.scope],
        )?;
    }
    Ok(rows.len())
}

fn tombstone(
    tx: &mut Transaction<'_>,
    kind: &str,
    scope: &str,
    item: &str,
    sha: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO purged_fingerprints VALUES ($1) ON CONFLICT DO NOTHING",
        &[&&fingerprint(kind, scope, item, sha)[..]],
    )?;
    Ok(())
}

fn remove(tx: &mut Transaction<'_>, id: i64) -> Result<()> {
    tx.execute("DELETE FROM items WHERE id=$1", &[&id])?;
    Ok(())
}

pub(super) fn begin(tx: &mut Transaction<'_>, machine: &str, project: &str) -> Result<i64> {
    Ok(tx.query_one(
        "INSERT INTO reconciliations(machine_id,project_id,barrier) VALUES ($1,$2,nextval('index_sequence'))
         ON CONFLICT(machine_id,project_id) DO UPDATE SET barrier=excluded.barrier,finished=false RETURNING barrier",
        &[&machine,&project],
    )?.get(0))
}

pub(super) fn reconcile(tx: &mut Transaction<'_>, manifest: &AmemReconcile) -> Result<usize> {
    let row = tx
        .query_opt(
            "SELECT barrier,finished FROM reconciliations WHERE machine_id=$1 AND project_id=$2",
            &[&manifest.machine_id, &manifest.project_id],
        )?
        .ok_or(ReconcileConflict)?;
    if row.get::<_, i64>(0) != manifest.barrier {
        return Err(ReconcileConflict.into());
    }
    if row.get::<_, bool>(1) {
        return Ok(0);
    }
    let rows = tx.query(
        "SELECT id,item_id,content_sha256,item_id=ANY($5) FROM items
         WHERE kind='amem' AND machine_id=$1 AND scope_id=$2 AND inserted_at_seq<$3
           AND NOT(item_id=ANY($4))",
        &[
            &manifest.machine_id,
            &manifest.project_id,
            &manifest.barrier,
            &manifest.entry_ids,
            &manifest.screened_entry_ids,
        ],
    )?;
    for row in &rows {
        if !row.get::<_, bool>(3) {
            tombstone(tx, "amem", &manifest.project_id, row.get(1), row.get(2))?;
        }
        remove(tx, row.get(0))?;
    }
    for item in &manifest.screened_entry_ids {
        super::skill_candidates::purge_amem_sources(tx, &manifest.project_id, Some(item))?;
    }
    tx.execute(
        "UPDATE reconciliations SET finished=true WHERE machine_id=$1 AND project_id=$2",
        &[&manifest.machine_id, &manifest.project_id],
    )?;
    Ok(rows.len())
}

pub(super) fn rescreen(tx: &mut Transaction<'_>, policy: &ScreenPolicy) -> Result<RescreenReport> {
    let mut report = RescreenReport::default();
    let mut after = 0_i64;
    loop {
        let rows = tx.query(
            "SELECT id,kind,scope_id,item_id,body FROM items WHERE id>$1 ORDER BY id LIMIT 32",
            &[&after],
        )?;
        if rows.is_empty() {
            break;
        }
        for row in rows {
            after = row.get(0);
            let scope: &str = row.get(2);
            let item: &str = row.get(3);
            let body = String::from_utf8(row.get(4))?;
            let path = format!("notes/{item}.md");
            let paths: &[&str] = if row.get::<_, &str>(1) == "vmem" {
                &[&path]
            } else {
                &[]
            };
            if let ScreenOutcome::Dropped(drops) = screen_item(
                ScreenItem {
                    text: &[&body, scope, item],
                    paths,
                },
                policy,
            ) {
                if row.get::<_, &str>(1) == "amem" {
                    super::skill_candidates::purge_amem_sources(tx, scope, Some(item))?;
                }
                remove(tx, after)?;
                report.removed += 1;
                report.drops.secret += drops.secret;
                report.drops.deny_path += drops.deny_path;
                report.drops.pii += drops.pii;
            }
        }
    }
    Ok(report)
}

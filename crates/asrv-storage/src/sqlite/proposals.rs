use rusqlite::{Connection, OptionalExtension, Row, TransactionBehavior, params};

use crate::{
    NewProposal, Proposal, ProposalAck, ProposalError, ProposalOrigin, ProposalPage, ProposalQuery,
    ProposalStatus, ProposalTarget, Result,
};

pub(super) const SCHEMA: &str = "
CREATE TABLE proposals (
    id INTEGER PRIMARY KEY,
    target TEXT NOT NULL CHECK (target IN ('amem', 'vmem')),
    scope_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'pulled', 'applied', 'rejected', 'stale')),
    local_receipt_id TEXT,
    draft TEXT NOT NULL CHECK (json_valid(draft))
) STRICT;
CREATE INDEX proposals_scope ON proposals(target, scope_id, id);
CREATE TABLE proposal_sources (
    proposal_id INTEGER NOT NULL REFERENCES proposals(id),
    source_id TEXT NOT NULL,
    sha256 TEXT NOT NULL CHECK (length(sha256) = 64),
    PRIMARY KEY (proposal_id, source_id)
) STRICT;
CREATE VIEW current_proposals AS
SELECT p.*, CASE WHEN p.status IN ('pending', 'pulled') AND EXISTS (
    SELECT 1 FROM proposal_sources s
    WHERE s.proposal_id = p.id AND CASE p.target
    WHEN 'vmem' THEN NOT EXISTS (
        SELECT 1 FROM vmem_notes n
        WHERE n.vault_id = p.scope_id AND n.stem = s.source_id AND n.content_sha256 = s.sha256
    )
    ELSE NOT EXISTS (
        SELECT 1 FROM amem_entries n
        WHERE n.project_id = p.scope_id AND n.entry_id = s.source_id AND n.content_sha256 = s.sha256
    ) END
) THEN 'stale' ELSE p.status END AS current_status
FROM proposals p;
";

pub(super) const LIFECYCLE_SCHEMA: &str = include_str!("proposal_lifecycle.sql");

pub(super) fn insert(db: &mut Connection, proposal: &NewProposal) -> Result<i64> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let id = insert_in_transaction(&tx, proposal)?;
    tx.commit()?;
    Ok(id)
}

pub(super) fn insert_in_transaction(
    tx: &rusqlite::Transaction<'_>,
    proposal: &NewProposal,
) -> Result<i64> {
    proposal.validate()?;
    let fingerprint = proposal.fingerprint()?;
    // Each insert scans the scope's decision history, so cost grows linearly with
    // applied and rejected drafts. Backfill and index fingerprints if large scopes
    // make this scan a bottleneck.
    let mut previous = tx.prepare(
        "SELECT id, draft FROM proposals WHERE target=?1 AND scope_id=?2
         AND status IN ('applied','rejected') ORDER BY id",
    )?;
    let mut rows = previous.query(params![proposal.target.as_str(), proposal.scope])?;
    while let Some(row) = rows.next()? {
        let old: NewProposal = serde_json::from_str(row.get_ref(1)?.as_str()?)?;
        if old.fingerprint()? == fingerprint {
            return Ok(row.get(0)?);
        }
    }
    let draft = serde_json::to_string(proposal)?;
    let id = tx.query_row(
        "INSERT INTO proposals (target, scope_id, draft) VALUES (?1, ?2, ?3) RETURNING id",
        params![proposal.target.as_str(), proposal.scope, draft],
        |row| row.get(0),
    )?;
    for source in &proposal.source_refs {
        tx.execute(
            "INSERT INTO proposal_sources VALUES (?1, ?2, ?3)",
            params![id, source.id, source.sha256],
        )?;
    }
    Ok(id)
}

pub(super) fn list(db: &Connection, query: &ProposalQuery) -> Result<ProposalPage> {
    query.validate()?;
    let mut statement = db.prepare(
        "SELECT id, current_status, draft, local_receipt_id
         FROM current_proposals
         WHERE target=?1 AND scope_id=?2 AND id>?3
           AND current_status=?4
         ORDER BY id LIMIT ?5",
    )?;
    let mut rows = statement.query(params![
        query.target.as_str(),
        query.scope,
        query.after_id,
        query.status.as_str(),
        query.limit + 1,
    ])?;
    let mut items = Vec::new();
    let mut next_after_id = None;
    while let Some(row) = rows.next()? {
        if items.len() == query.limit as usize {
            next_after_id = items.last().map(|item: &Proposal| item.id);
            break;
        }
        items.push(decode(read_fields(row)?)?);
    }
    Ok(ProposalPage {
        items,
        next_after_id,
    })
}

pub(super) fn ack_stale(db: &mut Connection, target: ProposalTarget, scope: &str) -> Result<u64> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let changed = tx.execute(
        "UPDATE proposals SET status='stale' WHERE id IN (
            SELECT id FROM current_proposals WHERE target=?1 AND scope_id=?2
            AND status IN ('pending','pulled') AND current_status='stale'
        )",
        params![target.as_str(), scope],
    )?;
    tx.commit()?;
    Ok(changed as u64)
}

pub(super) fn ack(db: &mut Connection, id: i64, ack: &ProposalAck) -> Result<Proposal> {
    ack.validate(id)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let (stored_status, fields) = tx
        .query_row(
            "SELECT id, current_status, draft, local_receipt_id, status
         FROM current_proposals WHERE id=?1",
            [id],
            |row| Ok((row.get::<_, String>(4)?, read_fields(row)?)),
        )
        .optional()?
        .ok_or(ProposalError::NotFound)?;
    let stored_status = ProposalStatus::from_db(&stored_status)?;
    let mut proposal = decode(fields)?;
    if proposal.status == ProposalStatus::Stale && ack.status != ProposalStatus::Stale {
        return Err(ProposalError::Stale.into());
    }
    if stored_status == ack.status {
        if ack.local_receipt_id.is_some() && ack.local_receipt_id != proposal.local_receipt_id {
            return Err(ProposalError::Conflict.into());
        }
        return Ok(proposal);
    }
    if !matches!(
        stored_status,
        ProposalStatus::Pending | ProposalStatus::Pulled
    ) {
        return Err(ProposalError::Conflict.into());
    }
    proposal.status = ack.status;
    if let Some(receipt) = &ack.local_receipt_id {
        proposal.local_receipt_id = Some(receipt.clone());
    }
    tx.execute(
        "UPDATE proposals SET status=?2, local_receipt_id=?3 WHERE id=?1",
        params![id, proposal.status.as_str(), proposal.local_receipt_id],
    )?;
    tx.commit()?;
    Ok(proposal)
}

type Fields = (i64, String, String, Option<String>);

fn read_fields(row: &Row<'_>) -> rusqlite::Result<Fields> {
    Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
}

fn decode((id, status, draft, local_receipt_id): Fields) -> Result<Proposal> {
    Ok(Proposal {
        id,
        status: ProposalStatus::from_db(&status)?,
        origin: ProposalOrigin::ModelDerived,
        draft: serde_json::from_str(&draft)?,
        local_receipt_id,
    })
}

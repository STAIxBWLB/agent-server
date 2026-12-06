use super::*;

pub(super) fn insert(tx: &mut Transaction<'_>, proposal: &NewProposal) -> Result<i64> {
    proposal.validate()?;
    let fingerprint = proposal.fingerprint()?;
    // Each insert scans the scope's decision history, so cost grows linearly with
    // applied and rejected drafts. Backfill and index fingerprints if large scopes
    // make this scan a bottleneck.
    for row in tx.query(
        "SELECT id, draft FROM proposals WHERE target=$1 AND scope_id=$2
         AND status IN ('applied','rejected') ORDER BY id",
        &[&proposal.target.as_str(), &proposal.scope],
    )? {
        let old: NewProposal = serde_json::from_str(row.get(1))?;
        if old.fingerprint()? == fingerprint {
            return Ok(row.get(0));
        }
    }
    let draft = serde_json::to_string(proposal)?;
    let id = tx
        .query_one(
            "INSERT INTO proposals(target,scope_id,draft) VALUES ($1,$2,$3) RETURNING id",
            &[&proposal.target.as_str(), &proposal.scope, &draft],
        )?
        .get(0);
    for source in &proposal.source_refs {
        tx.execute(
            "INSERT INTO proposal_sources VALUES ($1,$2,$3)",
            &[&id, &source.id, &source.sha256],
        )?;
        lineage::binding(tx, id, source, &proposal.scope)?;
    }
    Ok(id)
}

fn decode(row: &::postgres::Row) -> Result<Proposal> {
    Ok(Proposal {
        id: row.get(0),
        status: ProposalStatus::from_db(row.get(1))?,
        origin: ProposalOrigin::ModelDerived,
        draft: serde_json::from_str(row.get(2))?,
        local_receipt_id: row.get(3),
    })
}

pub(super) fn list(db: &mut Client, query: &ProposalQuery) -> Result<ProposalPage> {
    query.validate()?;
    let rows = db.query(
        "SELECT id,current_status,draft,receipt FROM current_proposals
         WHERE target=$1 AND scope_id=$2 AND id>$3
           AND current_status=$4
         ORDER BY id LIMIT $5",
        &[
            &query.target.as_str(),
            &query.scope,
            &query.after_id,
            &query.status.as_str(),
            &(i64::from(query.limit) + 1),
        ],
    )?;
    let items = rows
        .iter()
        .take(query.limit as usize)
        .map(decode)
        .collect::<Result<Vec<_>>>()?;
    let next_after_id = if rows.len() > items.len() {
        items.last().map(|item| item.id)
    } else {
        None
    };
    Ok(ProposalPage {
        items,
        next_after_id,
    })
}

pub(super) fn ack_stale(
    tx: &mut Transaction<'_>,
    target: ProposalTarget,
    scope: &str,
) -> Result<u64> {
    Ok(tx.execute(
        "UPDATE proposals SET status='stale' WHERE id IN (
            SELECT id FROM current_proposals WHERE target=$1 AND scope_id=$2
            AND status IN ('pending','pulled') AND current_status='stale'
        )",
        &[&target.as_str(), &scope],
    )?)
}

pub(super) fn ack(tx: &mut Transaction<'_>, id: i64, ack: &ProposalAck) -> Result<Proposal> {
    ack.validate(id)?;
    let row = tx
        .query_opt(
            "SELECT id,current_status,draft,receipt,status FROM current_proposals WHERE id=$1",
            &[&id],
        )?
        .ok_or(ProposalError::NotFound)?;
    let stored = ProposalStatus::from_db(row.get(4))?;
    let mut proposal = decode(&row)?;
    if proposal.status == ProposalStatus::Stale && ack.status != ProposalStatus::Stale {
        return Err(ProposalError::Stale.into());
    }
    if stored == ack.status {
        if ack.local_receipt_id.is_some() && ack.local_receipt_id != proposal.local_receipt_id {
            return Err(ProposalError::Conflict.into());
        }
        return Ok(proposal);
    }
    if !matches!(stored, ProposalStatus::Pending | ProposalStatus::Pulled) {
        return Err(ProposalError::Conflict.into());
    }
    proposal.status = ack.status;
    if let Some(receipt) = &ack.local_receipt_id {
        proposal.local_receipt_id = Some(receipt.clone());
    }
    tx.execute(
        "UPDATE proposals SET status=$2,receipt=$3 WHERE id=$1",
        &[&id, &proposal.status.as_str(), &proposal.local_receipt_id],
    )?;
    Ok(proposal)
}

pub(super) fn current_sources(tx: &mut Transaction<'_>, draft: &NewProposal) -> Result<bool> {
    for source in &draft.source_refs {
        if !tx.query_one(
            "SELECT EXISTS (SELECT 1 FROM items WHERE kind=$1 AND scope_id=$2 AND item_id=$3 AND (content_sha256=$4 OR $5))",
            &[&source.kind.as_str(),&draft.scope,&source.id,&source.sha256,&draft.source_is_existence_only(source)],
        )?.get::<_,bool>(0) {
            return Ok(false);
        }
    }
    Ok(true)
}

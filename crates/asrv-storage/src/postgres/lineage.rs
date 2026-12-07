use std::collections::{BTreeMap, BTreeSet};

use asrv_index::lineage::{MAX_NODES, Neighbours, walk};

use super::*;

pub(super) fn upsert(tx: &mut Transaction<'_>, edge: &LineageEdge) -> Result<()> {
    if !edge.from.valid() || !edge.to.valid() {
        return Err(invalid("invalid lineage endpoint"));
    }
    for node in [&edge.from, &edge.to] {
        tx.execute(
            "INSERT INTO lineage_nodes(ref,scope) VALUES ($1,$2) ON CONFLICT DO NOTHING",
            &[&node.reference, &node.scope.key()],
        )?;
    }
    tx.execute(
        "INSERT INTO lineage_edges SELECT src.id,dst.id FROM lineage_nodes src, lineage_nodes dst
         WHERE src.ref=$1 AND src.scope=$2 AND dst.ref=$3 AND dst.scope=$4 ON CONFLICT DO NOTHING",
        &[
            &edge.from.reference,
            &edge.from.scope.key(),
            &edge.to.reference,
            &edge.to.scope.key(),
        ],
    )?;
    Ok(())
}

pub(super) fn delete(db: &mut impl ::postgres::GenericClient, edge: &LineageEdge) -> Result<()> {
    db.execute(
        "DELETE FROM lineage_edges e USING lineage_nodes src,lineage_nodes dst
         WHERE e.src=src.id AND e.dst=dst.id AND src.ref=$1 AND src.scope=$2 AND dst.ref=$3 AND dst.scope=$4",
        &[&edge.from.reference,&edge.from.scope.key(),&edge.to.reference,&edge.to.scope.key()],
    )?;
    Ok(())
}

pub(super) fn binding(
    tx: &mut Transaction<'_>,
    proposal: i64,
    source: &ProposalSourceRef,
    project: &str,
) -> Result<()> {
    tx.execute(
        "INSERT INTO lineage_edges SELECT pn.id,sn.id
         FROM indexed_lineage_sources s JOIN lineage_nodes sn ON sn.ref=s.ref AND sn.scope=s.scope
         JOIN lineage_nodes pn ON pn.ref='proposal:' || $1::bigint AND pn.scope=s.scope
         WHERE s.kind=$2 AND s.scope_id=$3 AND s.item_id=$4 AND s.content_sha256=$5
         ON CONFLICT DO NOTHING",
        &[
            &proposal,
            &source.kind.as_str(),
            &project,
            &source.id,
            &source.sha256,
        ],
    )?;
    Ok(())
}

fn parsed(value: &str) -> Result<LineageScope> {
    LineageScope::parse(value)
        .ok_or_else(|| IndexError::Corrupt("invalid stored lineage scope").into())
}

pub(super) fn lookup(
    db: &mut Client,
    reference: &str,
    groups: &[BTreeSet<LineageScope>],
    extra: &[LineageScope],
) -> Result<LineageLookup> {
    let mut tx = db
        .build_transaction()
        .isolation_level(::postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()?;
    let scopes = tx.query(
        "SELECT scope FROM lineage_nodes WHERE ref=$1 ORDER BY scope COLLATE \"C\" LIMIT 2",
        &[&reference],
    )?;
    let scope = match scopes.as_slice() {
        [] => return Ok(LineageLookup::Missing),
        [row] => parsed(row.get(0))?,
        _ => return Ok(LineageLookup::Ambiguous),
    };
    let allowed: Vec<String> = groups
        .iter()
        .filter(|group| group.contains(&scope))
        .flatten()
        .chain(extra)
        .chain([&scope])
        .map(LineageScope::key)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let mut ids = BTreeMap::new();
    let graph = walk(
        LineageNode {
            reference: reference.into(),
            scope,
        },
        |node| neighbours(&mut tx, node, &allowed, &mut ids),
    )?;
    tx.commit()?;
    Ok(LineageLookup::Found(graph))
}

fn neighbours(
    tx: &mut Transaction<'_>,
    node: &LineageNode,
    allowed: &[String],
    ids: &mut BTreeMap<LineageNode, i64>,
) -> Result<Neighbours> {
    let id = if let Some(id) = ids.get(node) {
        *id
    } else if let Some(row) = tx.query_opt(
        "SELECT id FROM lineage_nodes WHERE ref=$1 AND scope=$2",
        &[&node.reference, &node.scope.key()],
    )? {
        row.get(0)
    } else {
        return Ok(Neighbours::default());
    };
    let rows = tx.query(
        "WITH adjacent AS (
           SELECT src,dst FROM lineage_edges WHERE src=$1
           UNION ALL SELECT src,dst FROM lineage_edges WHERE dst=$1 AND src<>$1
         )
         SELECT a.ref,a.scope,b.ref,b.scope,a.id,b.id
         FROM adjacent e JOIN lineage_nodes a ON a.id=e.src JOIN lineage_nodes b ON b.id=e.dst
         WHERE a.scope=ANY($2) AND b.scope=ANY($2)
         ORDER BY a.ref COLLATE \"C\",a.scope COLLATE \"C\",b.ref COLLATE \"C\",b.scope COLLATE \"C\" LIMIT $3",
        &[&id,&allowed,&((2 * MAX_NODES + 1) as i64)],
    )?;
    let more = rows.len() > 2 * MAX_NODES;
    let mut edges = Vec::new();
    for row in rows.into_iter().take(2 * MAX_NODES) {
        let from = LineageNode {
            reference: row.get(0),
            scope: parsed(row.get(1))?,
        };
        let to = LineageNode {
            reference: row.get(2),
            scope: parsed(row.get(3))?,
        };
        ids.insert(from.clone(), row.get(4));
        ids.insert(to.clone(), row.get(5));
        edges.push(LineageEdge { from, to });
    }
    let boundary = tx.query_one(
        "SELECT EXISTS (
          SELECT 1 FROM lineage_edges e JOIN lineage_nodes n ON n.id=e.dst WHERE e.src=$1 AND NOT(n.scope=ANY($2))
          UNION ALL
          SELECT 1 FROM lineage_edges e JOIN lineage_nodes n ON n.id=e.src WHERE e.dst=$1 AND NOT(n.scope=ANY($2))
        )", &[&id,&allowed],
    )?.get(0);
    Ok(Neighbours {
        edges,
        boundary,
        more,
    })
}

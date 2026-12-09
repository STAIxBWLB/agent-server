use std::collections::BTreeSet;

use asrv_index::lineage::{LineageEdge, LineageNode, LineageScope, MAX_NODES, Neighbours, walk};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{LineageLookup, Result};

const MAX_ADJACENT: usize = 2 * MAX_NODES;

pub(super) const SCHEMA: &str = "
CREATE TABLE lineage_nodes (
    id INTEGER PRIMARY KEY,
    ref TEXT NOT NULL,
    scope TEXT NOT NULL,
    UNIQUE (ref, scope)
) STRICT;
CREATE TABLE lineage_edges (
    src INTEGER NOT NULL REFERENCES lineage_nodes(id) ON DELETE CASCADE,
    dst INTEGER NOT NULL REFERENCES lineage_nodes(id) ON DELETE CASCADE,
    PRIMARY KEY (src, dst)
) STRICT;
CREATE INDEX lineage_edges_dst ON lineage_edges(dst, src);

CREATE VIEW indexed_lineage_sources AS
    SELECT 'mem:' || entry_id AS ref, 'project:' || project_id AS scope,
           'amem' AS target, project_id AS scope_id, entry_id AS source_id, content_sha256
    FROM amem_entries
    UNION ALL
    SELECT 'vault:' || vault_id || ':' || stem, 'vault:' || vault_id,
           'vmem', vault_id, stem, content_sha256
    FROM vmem_notes;
CREATE VIEW proposal_lineage_nodes AS
    SELECT id, 'proposal:' || id AS ref,
           CASE target WHEN 'amem' THEN 'project:' ELSE 'vault:' END || scope_id AS scope,
           target, scope_id
    FROM proposals;

INSERT INTO lineage_nodes(ref, scope) SELECT ref, scope FROM indexed_lineage_sources;
INSERT INTO lineage_nodes(ref, scope) SELECT ref, scope FROM proposal_lineage_nodes;

CREATE VIEW bound_lineage_edges AS
    SELECT p.id AS proposal_id, ps.source_id, pn.id AS src, sn.id AS dst
    FROM proposal_sources ps
    JOIN proposal_lineage_nodes p ON p.id = ps.proposal_id
    JOIN lineage_nodes pn ON pn.ref = p.ref AND pn.scope = p.scope
    JOIN indexed_lineage_sources s ON s.scope_id = p.scope_id AND s.target = p.target
        AND s.source_id = ps.source_id AND s.content_sha256 = ps.sha256
    JOIN lineage_nodes sn ON sn.ref = s.ref AND sn.scope = s.scope;

INSERT INTO lineage_edges SELECT src, dst FROM bound_lineage_edges;

-- These triggers run inside the canonical index and proposal write transactions.
CREATE TRIGGER lineage_amem_insert AFTER INSERT ON amem_entries BEGIN
    INSERT OR IGNORE INTO lineage_nodes(ref, scope)
        VALUES ('mem:' || NEW.entry_id, 'project:' || NEW.project_id);
END;
CREATE TRIGGER lineage_vmem_insert AFTER INSERT ON vmem_notes BEGIN
    INSERT OR IGNORE INTO lineage_nodes(ref, scope)
        VALUES ('vault:' || NEW.vault_id || ':' || NEW.stem, 'vault:' || NEW.vault_id);
END;
CREATE TRIGGER lineage_amem_delete AFTER DELETE ON amem_entries BEGIN
    DELETE FROM lineage_nodes WHERE ref = 'mem:' || OLD.entry_id AND scope = 'project:' || OLD.project_id;
END;
CREATE TRIGGER lineage_vmem_delete AFTER DELETE ON vmem_notes BEGIN
    DELETE FROM lineage_nodes WHERE ref = 'vault:' || OLD.vault_id || ':' || OLD.stem
        AND scope = 'vault:' || OLD.vault_id;
END;
CREATE TRIGGER lineage_vmem_revision AFTER UPDATE OF content_sha256 ON vmem_notes
WHEN OLD.content_sha256 <> NEW.content_sha256 BEGIN
    DELETE FROM lineage_edges WHERE dst = (SELECT id FROM lineage_nodes
        WHERE ref = 'vault:' || OLD.vault_id || ':' || OLD.stem AND scope = 'vault:' || OLD.vault_id)
        AND src IN (SELECT id FROM lineage_nodes WHERE ref GLOB 'proposal:*');
END;
CREATE TRIGGER lineage_proposal_insert AFTER INSERT ON proposals BEGIN
    INSERT INTO lineage_nodes(ref, scope) SELECT ref, scope FROM proposal_lineage_nodes WHERE id = NEW.id;
END;
CREATE TRIGGER lineage_proposal_delete AFTER DELETE ON proposals BEGIN
    DELETE FROM lineage_nodes WHERE ref = 'proposal:' || OLD.id
        AND scope = CASE OLD.target WHEN 'amem' THEN 'project:' ELSE 'vault:' END || OLD.scope_id;
END;
CREATE TRIGGER lineage_binding_insert AFTER INSERT ON proposal_sources BEGIN
    INSERT OR IGNORE INTO lineage_edges
        SELECT src, dst FROM bound_lineage_edges WHERE proposal_id = NEW.proposal_id AND source_id = NEW.source_id;
END;
";

pub(super) fn upsert(db: &mut Connection, edge: &LineageEdge) -> Result<()> {
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    upsert_in(&tx, edge)?;
    tx.commit()?;
    Ok(())
}

pub(super) fn upsert_in(tx: &Connection, edge: &LineageEdge) -> Result<()> {
    for node in [&edge.from, &edge.to] {
        if !node.valid() {
            return Err("invalid lineage endpoint".into());
        }
    }
    for node in [&edge.from, &edge.to] {
        tx.execute(
            "INSERT OR IGNORE INTO lineage_nodes(ref, scope) VALUES (?1, ?2)",
            params![node.reference, node.scope.key()],
        )?;
    }
    tx.execute(
        "INSERT OR IGNORE INTO lineage_edges
         SELECT a.id, b.id FROM lineage_nodes a, lineage_nodes b
         WHERE a.ref=?1 AND a.scope=?2 AND b.ref=?3 AND b.scope=?4",
        params![
            edge.from.reference,
            edge.from.scope.key(),
            edge.to.reference,
            edge.to.scope.key()
        ],
    )?;
    Ok(())
}

pub(super) fn delete(db: &Connection, edge: &LineageEdge) -> Result<()> {
    db.execute(
        "DELETE FROM lineage_edges
         WHERE src=(SELECT id FROM lineage_nodes WHERE ref=?1 AND scope=?2)
           AND dst=(SELECT id FROM lineage_nodes WHERE ref=?3 AND scope=?4)",
        params![
            edge.from.reference,
            edge.from.scope.key(),
            edge.to.reference,
            edge.to.scope.key()
        ],
    )?;
    Ok(())
}

pub(super) fn lookup(
    db: &mut Connection,
    reference: &str,
    groups: &[BTreeSet<LineageScope>],
    extra: &[LineageScope],
) -> Result<LineageLookup> {
    let tx = db.transaction()?;
    let mut stmt =
        tx.prepare("SELECT scope FROM lineage_nodes WHERE ref=?1 ORDER BY scope LIMIT 2")?;
    let scopes = stmt
        .query_map([reference], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let scope = match scopes.as_slice() {
        [] => return Ok(LineageLookup::Missing),
        [scope] => parse_scope(scope)?,
        _ => return Ok(LineageLookup::Ambiguous),
    };
    let allowed: BTreeSet<_> = groups
        .iter()
        .filter(|group| group.contains(&scope))
        .flatten()
        .chain(extra)
        .chain([&scope])
        .map(LineageScope::key)
        .collect();
    let keys = serde_json::to_string(&allowed)?;
    let graph = walk(
        LineageNode {
            reference: reference.into(),
            scope,
        },
        |node| neighbours(&tx, node, &keys),
    )?;
    Ok(LineageLookup::Found(graph))
}

fn parse_scope(key: &str) -> Result<LineageScope> {
    LineageScope::parse(key).ok_or_else(|| "invalid stored lineage scope".into())
}

fn neighbours(db: &Connection, node: &LineageNode, keys: &str) -> Result<Neighbours> {
    let Some(id) = db
        .query_row(
            "SELECT id FROM lineage_nodes WHERE ref=?1 AND scope=?2",
            params![node.reference, node.scope.key()],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
    else {
        return Ok(Neighbours::default());
    };
    let sql = "
        WITH allowed AS (SELECT value FROM json_each(?2)),
        adjacent AS (
            SELECT src, dst FROM lineage_edges WHERE src=?1
            UNION ALL
            SELECT src, dst FROM lineage_edges WHERE dst=?1 AND src<>?1
        )
        SELECT a.ref, a.scope, b.ref, b.scope
        FROM adjacent e JOIN lineage_nodes a ON a.id=e.src JOIN lineage_nodes b ON b.id=e.dst
        WHERE a.scope IN allowed AND b.scope IN allowed
        ORDER BY a.ref, a.scope, b.ref, b.scope LIMIT ?3";
    let mut statement = db.prepare_cached(sql)?;
    let mut rows = statement.query(params![id, keys, MAX_ADJACENT as i64 + 1])?;
    let mut batch = Neighbours::default();
    while let Some(row) = rows.next()? {
        if batch.edges.len() == MAX_ADJACENT {
            batch.more = true;
            break;
        }
        batch.edges.push(LineageEdge {
            from: LineageNode {
                reference: row.get(0)?,
                scope: parse_scope(&row.get::<_, String>(1)?)?,
            },
            to: LineageNode {
                reference: row.get(2)?,
                scope: parse_scope(&row.get::<_, String>(3)?)?,
            },
        });
    }
    batch.boundary = db.query_row(
        "WITH allowed AS (SELECT value FROM json_each(?2))
         SELECT EXISTS (
             SELECT 1 FROM lineage_edges e JOIN lineage_nodes n ON n.id=e.dst
             WHERE e.src=?1 AND n.scope NOT IN allowed
             UNION ALL
             SELECT 1 FROM lineage_edges e JOIN lineage_nodes n ON n.id=e.src
             WHERE e.dst=?1 AND n.scope NOT IN allowed
         )",
        params![id, keys],
        |row| row.get(0),
    )?;
    Ok(batch)
}

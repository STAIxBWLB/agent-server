use rusqlite::{Connection, Error, OptionalExtension, Result, TransactionBehavior, params};

use crate::{
    EmbeddingNamespace,
    vector::{dot, encode},
};

/// Append to the consumer's ordered migration list.
pub const HYBRID_SCHEMA: &str = "
CREATE TABLE amem_entries (
    id INTEGER PRIMARY KEY,
    entry_id TEXT UNIQUE NOT NULL,
    machine_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    content_sha256 TEXT NOT NULL
) STRICT;
CREATE TABLE vmem_notes (
    id INTEGER PRIMARY KEY,
    vault_id TEXT NOT NULL,
    stem TEXT NOT NULL,
    machine_id TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    UNIQUE (vault_id, stem)
) STRICT;
CREATE VIRTUAL TABLE fts_items USING fts5(
    body, kind UNINDEXED, scope_id UNINDEXED, item_id UNINDEXED, content_sha256 UNINDEXED
);
CREATE TABLE embedding_namespaces (
    id TEXT PRIMARY KEY NOT NULL,
    model TEXT NOT NULL,
    version TEXT NOT NULL,
    dimensions INTEGER NOT NULL CHECK (dimensions > 0)
) STRICT;
CREATE TABLE item_vectors (
    namespace_id TEXT NOT NULL REFERENCES embedding_namespaces(id),
    kind TEXT NOT NULL CHECK (kind IN ('amem', 'vmem')),
    scope_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    vector BLOB NOT NULL CHECK (length(vector) > 0 AND length(vector) % 4 = 0),
    PRIMARY KEY (namespace_id, kind, scope_id, item_id)
) STRICT;
CREATE INDEX item_vectors_item ON item_vectors(kind, scope_id, item_id);
";

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ItemScope {
    Amem,
    Vmem,
}

impl ItemScope {
    fn sql(self) -> &'static str {
        match self {
            Self::Amem => "amem",
            Self::Vmem => "vmem",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ItemKey {
    pub scope: ItemScope,
    pub scope_id: String,
    pub item_id: String,
}

pub struct IndexItem<'a> {
    pub key: &'a ItemKey,
    pub machine_id: &'a str,
    pub session_id: Option<&'a str>,
    pub content_sha256: &'a str,
    pub body: &'a str,
}

pub struct ItemVector<'a> {
    pub key: &'a ItemKey,
    pub expected_sha256: &'a str,
    pub values: &'a [f32],
}

#[derive(Clone, Copy, Debug, Default)]
pub struct SearchFilter<'a> {
    pub scope: Option<ItemScope>,
    pub project_id: Option<&'a str>,
    pub vault_id: Option<&'a str>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchHit {
    pub key: ItemKey,
    pub content_sha256: String,
    pub score: f64,
}

pub struct HybridIndex<'a> {
    connection: &'a mut Connection,
}

fn key_from_row(row: &rusqlite::Row<'_>) -> Result<ItemKey> {
    let kind: String = row.get(0)?;
    let scope = match kind.as_str() {
        "amem" => ItemScope::Amem,
        "vmem" => ItemScope::Vmem,
        _ => return Err(Error::InvalidQuery),
    };
    Ok(ItemKey {
        scope,
        scope_id: row.get(1)?,
        item_id: row.get(2)?,
    })
}

impl<'a> HybridIndex<'a> {
    pub fn new(connection: &'a mut Connection) -> Self {
        Self { connection }
    }

    /// Persist attributed, screened content and invalidate vectors for previous revisions.
    pub fn upsert_items(&mut self, items: &[IndexItem<'_>]) -> Result<()> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        for item in items {
            let key = item.key;
            if key.scope_id.trim().is_empty()
                || key.item_id.trim().is_empty()
                || item.machine_id.trim().is_empty()
                || item.content_sha256.len() != 64
                || !item
                    .content_sha256
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit())
            {
                return Err(Error::InvalidQuery);
            }
            // Use disjoint rowid ranges so FTS updates can look up a row directly.
            let fts_id: i64 = match key.scope {
                ItemScope::Amem => {
                    let session = item
                        .session_id
                        .filter(|id| !id.trim().is_empty())
                        .ok_or(Error::InvalidQuery)?;
                    tx.query_row(
                        "INSERT INTO amem_entries(entry_id, machine_id, session_id, project_id, content_sha256) VALUES (?1, ?2, ?3, ?4, ?5)
                         ON CONFLICT(entry_id) DO UPDATE SET entry_id = excluded.entry_id
                         WHERE machine_id = excluded.machine_id AND session_id = excluded.session_id
                           AND project_id = excluded.project_id AND content_sha256 = excluded.content_sha256
                         RETURNING -rowid",
                        params![key.item_id, item.machine_id, session, key.scope_id, item.content_sha256],
                        |row| row.get(0),
                    )?
                }
                ItemScope::Vmem => tx.query_row(
                    "INSERT INTO vmem_notes(vault_id, stem, machine_id, content_sha256) VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(vault_id, stem) DO UPDATE SET
                       machine_id = excluded.machine_id, content_sha256 = excluded.content_sha256
                     RETURNING rowid",
                    params![key.scope_id, key.item_id, item.machine_id, item.content_sha256],
                    |row| row.get(0),
                )?,
            };
            let indexed: Option<String> = tx
                .query_row(
                    "SELECT content_sha256 FROM fts_items WHERE rowid = ?1",
                    [fts_id],
                    |row| row.get(0),
                )
                .optional()?;
            if indexed.as_deref() == Some(item.content_sha256) {
                continue;
            }
            let identity = params![
                key.scope.sql(),
                key.scope_id,
                key.item_id,
                item.content_sha256
            ];
            tx.execute(
                "DELETE FROM item_vectors WHERE kind = ?1 AND scope_id = ?2 AND item_id = ?3
                   AND content_sha256 <> ?4",
                identity,
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO fts_items(rowid, kind, scope_id, item_id, content_sha256, body)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![fts_id, key.scope.sql(), key.scope_id, key.item_id, item.content_sha256, item.body],
            )?;
        }
        tx.commit()
    }

    /// Write vectors only for the content revision that was embedded.
    pub fn put_vectors(
        &mut self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[ItemVector<'_>],
    ) -> Result<()> {
        if vectors.is_empty() {
            return Ok(());
        }
        let id = namespace.id();
        let dimensions = i64::try_from(namespace.dimensions).map_err(|_| Error::InvalidQuery)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO embedding_namespaces VALUES (?1, ?2, ?3, ?4) ON CONFLICT(id) DO NOTHING",
            params![id, namespace.model, namespace.version, dimensions],
        )?;
        for vector in vectors {
            namespace.validate(vector.values)?;
            let key = vector.key;
            let current: bool = match key.scope {
                ItemScope::Amem => tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM amem_entries
                       WHERE project_id = ?1 AND entry_id = ?2 AND content_sha256 = ?3)",
                    params![key.scope_id, key.item_id, vector.expected_sha256],
                    |row| row.get(0),
                )?,
                ItemScope::Vmem => tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM vmem_notes
                       WHERE vault_id = ?1 AND stem = ?2 AND content_sha256 = ?3)",
                    params![key.scope_id, key.item_id, vector.expected_sha256],
                    |row| row.get(0),
                )?,
            };
            if !current {
                return Err(Error::InvalidQuery);
            }
            tx.execute(
                "INSERT INTO item_vectors VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(namespace_id, kind, scope_id, item_id) DO UPDATE SET
                   content_sha256 = excluded.content_sha256, vector = excluded.vector",
                params![
                    id,
                    key.scope.sql(),
                    key.scope_id,
                    key.item_id,
                    vector.expected_sha256,
                    encode(vector.values)
                ],
            )?;
        }
        tx.commit()
    }

    pub fn search_lexical(
        &self,
        query: &str,
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        let query = query
            .split_whitespace()
            .map(|word| format!("\"{}\"", word.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(" AND ");
        if query.is_empty() || limit == 0 {
            return Ok(Vec::new());
        }
        let mut stmt = self.connection.prepare(
            "SELECT kind, scope_id, item_id, content_sha256, -bm25(fts_items) AS score
             FROM fts_items WHERE fts_items MATCH ?1
               AND (?2 IS NULL OR kind = ?2)
               AND ((?3 IS NULL AND ?4 IS NULL)
                    OR (kind = 'amem' AND scope_id = ?3)
                    OR (kind = 'vmem' AND scope_id = ?4))
             ORDER BY score DESC, kind, scope_id, item_id LIMIT ?5",
        )?;
        stmt.query_map(
            params![
                query,
                filter.scope.map(ItemScope::sql),
                filter.project_id,
                filter.vault_id,
                i64::try_from(limit).unwrap_or(i64::MAX)
            ],
            |row| {
                Ok(SearchHit {
                    key: key_from_row(row)?,
                    content_sha256: row.get(3)?,
                    score: row.get(4)?,
                })
            },
        )?
        .collect()
    }

    pub fn search_vector(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        query: &[f32],
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        namespace.validate(query)?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut stmt = self.connection.prepare(
            "SELECT kind, scope_id, item_id, content_sha256, vector
             FROM item_vectors WHERE namespace_id = ?1
               AND (?2 IS NULL OR kind = ?2)
               AND ((?3 IS NULL AND ?4 IS NULL)
                    OR (kind = 'amem' AND scope_id = ?3)
                    OR (kind = 'vmem' AND scope_id = ?4))",
        )?;
        let mut rows = stmt.query(params![
            namespace.id(),
            filter.scope.map(ItemScope::sql),
            filter.project_id,
            filter.vault_id
        ])?;
        let mut hits = Vec::new();
        while let Some(row) = rows.next()? {
            hits.push(SearchHit {
                key: key_from_row(row)?,
                content_sha256: row.get(3)?,
                score: dot(
                    row.get_ref(4)?.as_blob().map_err(|_| Error::InvalidQuery)?,
                    query,
                )?,
            });
        }
        hits.sort_by(|a, b| b.score.total_cmp(&a.score).then_with(|| a.key.cmp(&b.key)));
        hits.truncate(limit);
        Ok(hits)
    }
}

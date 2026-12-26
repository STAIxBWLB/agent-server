//! Read-only SQLite snapshot and canonical row projections.

mod tables;

use std::path::Path;

use rusqlite::{Connection, OpenFlags, Transaction, types::ValueRef};

use crate::migrate::{Cell, MigrationError, MigrationResult, SQLITE_SCHEMA, SkippedStages};

pub(crate) use tables::PROJECTIONS;

fn decode(value: ValueRef<'_>) -> MigrationResult<Cell> {
    match value {
        ValueRef::Null => Ok(Cell::Null),
        ValueRef::Integer(value) => Ok(Cell::Integer(value)),
        ValueRef::Text(value) => Ok(Cell::Text(
            String::from_utf8(value.to_vec()).map_err(|_| MigrationError::Source)?,
        )),
        ValueRef::Blob(value) => Ok(Cell::Bytes(value.to_vec())),
        ValueRef::Real(_) => Err(MigrationError::Source),
    }
}

fn table_exists(source: &Connection, table: &str) -> MigrationResult<bool> {
    source
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1)",
            [table],
            |row| row.get(0),
        )
        .map_err(|_| MigrationError::Source)
}

fn source_preflight(source: &Connection) -> MigrationResult<(u32, SkippedStages, u64)> {
    let schema = asrv_index::schema_version(source).map_err(|_| MigrationError::Source)?;
    if !matches!(schema, 13..=SQLITE_SCHEMA) {
        return Err(MigrationError::SourceSchema(schema));
    }
    let oversized: bool = source
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM embedding_namespaces WHERE dimensions>16000)",
            [],
            |row| row.get(0),
        )
        .map_err(|_| MigrationError::Source)?;
    if oversized {
        return Err(MigrationError::OversizedNamespace);
    }
    let mut list=source.prepare("SELECT name FROM pragma_table_list WHERE schema='main' AND type IN ('table','virtual')")
        .map_err(|_|MigrationError::Source)?;
    for row in list
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|_| MigrationError::Source)?
    {
        let name = row.map_err(|_| MigrationError::Source)?;
        if (schema < 20 && matches!(name.as_str(), "ares_links" | "ares_cursors"))
            || (schema < 21 && matches!(name.as_str(), "ares_pending_owners" | "ares_takeovers"))
            || (schema < 22 && name == "room_store_marker")
            || (schema < 23 && matches!(name.as_str(), "ahub_events" | "ahub_cursors"))
            || (schema < 27 && matches!(name.as_str(), "skill_candidate_jobs" | "skill_candidates"))
            || (schema < 28 && name == "ahub_losses")
            || (schema < 31 && name == "ahub_executions")
            // Export continuations belong to one running server. The target
            // starts its own revision sequence, independent of the source.
            || (schema < 29 && name == "adec_dataset_revisions")
            || (!tables::SOURCE_TABLES.contains(&name.as_str())
                && !matches!(name.as_str(), "sqlite_schema" | "adec_shadows"))
        {
            return Err(MigrationError::UnknownTable);
        }
    }
    // PostgreSQL has a single error column. Valid asrv writes never populate both.
    let ambiguous: bool = source
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs
        WHERE error_class IS NOT NULL AND enrichment_error_class IS NOT NULL)",
            [],
            |row| row.get(0),
        )
        .map_err(|_| MigrationError::Source)?;
    if ambiguous {
        return Err(MigrationError::UnknownTable);
    }
    let mut skipped_stmt = source
        .prepare(
            "SELECT s.namespace_id FROM embedding_stages s
         WHERE NOT EXISTS(SELECT 1 FROM embedding_namespaces n WHERE n.id=s.namespace_id)
         ORDER BY s.namespace_id",
        )
        .map_err(|_| MigrationError::Source)?;
    let namespace_ids = skipped_stmt
        .query_map([], |row| row.get(0))
        .map_err(|_| MigrationError::Source)?
        .collect::<rusqlite::Result<Vec<String>>>()
        .map_err(|_| MigrationError::Source)?;
    let skipped_shadow_rows = if table_exists(source, "adec_shadows")? {
        let count: i64 = source
            .query_row("SELECT count(*) FROM adec_shadows", [], |row| row.get(0))
            .map_err(|_| MigrationError::Source)?;
        u64::try_from(count).map_err(|_| MigrationError::Source)?
    } else {
        0
    };
    Ok((
        schema,
        SkippedStages {
            count: namespace_ids.len(),
            namespace_ids,
            next_step: "Run asrv index rebuild --provider NAME after cutover for each skipped stage.",
        },
        skipped_shadow_rows,
    ))
}

fn data_version(source: &Connection) -> MigrationResult<i64> {
    source
        .pragma_query_value(None, "data_version", |row| row.get(0))
        .map_err(|_| MigrationError::Source)
}

pub(crate) struct Snapshot<'db> {
    source: &'db Connection,
    transaction: Transaction<'db>,
    version: i64,
    pub schema: u32,
    pub skipped_stages: SkippedStages,
    pub skipped_shadow_rows: u64,
    pub index_sequence: i64,
}

pub(crate) fn with_snapshot<T>(
    path: &Path,
    read: impl FnOnce(Snapshot<'_>) -> MigrationResult<T>,
) -> MigrationResult<T> {
    let source = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| MigrationError::Source)?;
    let version = data_version(&source)?;
    let transaction = source
        .unchecked_transaction()
        .map_err(|_| MigrationError::Source)?;
    let (schema, skipped_stages, skipped_shadow_rows) = source_preflight(&transaction)?;
    let index_sequence = transaction
        .query_row("SELECT seq FROM index_sequence WHERE id=1", [], |row| {
            row.get(0)
        })
        .map_err(|_| MigrationError::Source)?;
    read(Snapshot {
        source: &source,
        transaction,
        version,
        schema,
        skipped_stages,
        skipped_shadow_rows,
        index_sequence,
    })
}

impl Snapshot<'_> {
    pub(crate) fn projections(&self) -> Vec<tables::Projection> {
        PROJECTIONS
            .iter()
            .copied()
            // Schemas before 16 have no arev tables; their targets stay empty.
            .filter(|projection| self.schema >= 16 || !projection.table.name.starts_with("arev_"))
            .filter(|projection| self.schema >= 18 || !projection.table.name.starts_with("adec_"))
            .filter(|projection| {
                self.schema >= 19
                    || !matches!(projection.table.name, "distill_jobs" | "capture_sources")
            })
            .filter(|projection| self.schema >= 20 || !projection.table.name.starts_with("ares_"))
            .filter(|projection| {
                self.schema >= 21
                    || !matches!(
                        projection.table.name,
                        "ares_pending_owners" | "ares_takeovers"
                    )
            })
            .filter(|projection| self.schema >= 22 || projection.table.name != "room_store_marker")
            .filter(|projection| self.schema >= 23 || !projection.table.name.starts_with("ahub_"))
            .filter(|projection| {
                self.schema >= 25 || projection.table.name != "arev_descriptor_vectors"
            })
            .filter(|projection| {
                self.schema >= 27
                    || !matches!(
                        projection.table.name,
                        "skill_candidate_jobs" | "skill_candidates"
                    )
            })
            .filter(|projection| self.schema >= 28 || projection.table.name != "ahub_losses")
            .filter(|projection| self.schema >= 31 || projection.table.name != "ahub_executions")
            .map(|mut projection| {
                if self.schema == 13 && projection.table.name == "llm_usage" {
                    projection.query = "SELECT id,job_id,task_class,provider,model,prompt_tokens,
                    completion_tokens,latency_ms,status,NULL FROM llm_usage_log";
                }
                projection
            })
            .collect()
    }

    pub(crate) fn read_rows(
        &self,
        projection: &tables::Projection,
        mut consume: impl FnMut(Vec<Cell>) -> MigrationResult<()>,
    ) -> MigrationResult<()> {
        let name = projection.table.name;
        let mut statement = self
            .transaction
            .prepare(&format!(
                "{} {}",
                tables::item_ids(self.schema),
                projection.query
            ))
            .map_err(|_| MigrationError::Copy(name))?;
        let fields = statement.column_count();
        let mut rows = statement
            .query([])
            .map_err(|_| MigrationError::Copy(name))?;
        while let Some(row) = rows.next().map_err(|_| MigrationError::Copy(name))? {
            let cells = (0..fields)
                .map(|i| decode(row.get_ref(i).map_err(|_| MigrationError::Copy(name))?))
                .collect::<MigrationResult<Vec<_>>>()?;
            consume(cells)?;
        }
        Ok(())
    }

    pub(crate) fn delta_sequence(&self) -> MigrationResult<i64> {
        self.transaction
            .query_row(
                "SELECT coalesce(max(seq),0) FROM sqlite_sequence WHERE name='vector_deltas'",
                [],
                |row| row.get(0),
            )
            .map_err(|_| MigrationError::Source)
    }

    pub(crate) fn finish(self) -> MigrationResult<()> {
        self.transaction
            .commit()
            .map_err(|_| MigrationError::Source)?;
        if data_version(self.source)? != self.version {
            return Err(MigrationError::SourceChanged);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

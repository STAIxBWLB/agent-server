//! PostgreSQL migration destination, canonical verification and derived indexes.

use ::postgres::{
    GenericClient, Statement, Transaction,
    types::{ToSql, Type},
};

use crate::migrate::{
    Cell, MigrationError, MigrationResult, Table, TableManifest, manifest, row_hash,
};

use super::{MIGRATIONS, PostgresStorageBackend, ingest::lexical_document, inspect_target};

pub(crate) fn check_empty(
    url: &str,
    schema: &str,
    password: Option<&str>,
) -> MigrationResult<usize> {
    let mut target = inspect_target(url, schema, password).map_err(|_| MigrationError::Target)?;
    target_empty(&mut target, schema)?;
    Ok(MIGRATIONS.len())
}

pub(crate) fn with_import<T>(
    url: &str,
    schema: &str,
    password: Option<&str>,
    copy: impl FnOnce(&mut Import<'_, '_>) -> MigrationResult<T>,
) -> MigrationResult<T> {
    let backend = PostgresStorageBackend::connect_with_password(url, schema, password)
        .map_err(|_| MigrationError::Target)?;
    backend.write(|transaction| {
        target_empty(transaction, schema)?;
        transaction.batch_execute("ALTER TABLE items DISABLE TRIGGER USER; ALTER TABLE proposals DISABLE TRIGGER USER;")
            .map_err(|_| MigrationError::Target)?;
        Ok(copy(&mut Import { transaction })?)
    }).map_err(|error| error.downcast::<MigrationError>().map_or(MigrationError::Target, |error| *error))
}

pub(crate) struct Import<'tx, 'db> {
    transaction: &'tx mut Transaction<'db>,
}

impl Import<'_, '_> {
    pub(crate) fn prepare_insert(&mut self, table: &Table) -> MigrationResult<Statement> {
        let name = table.name;
        let fields = table.columns.split(',').count();
        let mut args: Vec<_> = (1..=fields).map(|i| format!("${i}")).collect();
        let mut cols = table.columns.to_owned();
        if name == "vectors" {
            args[4].push_str("::real[]::vector");
        } else if name == "arev_descriptor_vectors" {
            args[2].push_str("::real[]::vector");
        }
        if name == "items" {
            cols.push_str(",document,cjk_document,cjk_text,cjk_exact");
            // The body is the last projected column; the derived columns follow it.
            args.extend([
                format!("to_tsvector('simple',${})", fields + 1),
                format!("strip(to_tsvector('simple',${}))", fields + 2),
                format!("${}", fields + 3),
                format!("${}", fields + 4),
            ]);
        }
        let clause = if table.identity {
            " OVERRIDING SYSTEM VALUE"
        } else {
            ""
        };
        self.transaction
            .prepare(&format!(
                "INSERT INTO {name}({cols}){clause} VALUES ({})",
                args.join(",")
            ))
            .map_err(|_| MigrationError::Copy(name))
    }

    pub(crate) fn insert(
        &mut self,
        table: &Table,
        stmt: &Statement,
        mut values: Vec<Cell>,
    ) -> MigrationResult<()> {
        let name = table.name;
        if name == "items" {
            let Some(Cell::Bytes(body)) = values.last() else {
                return Err(MigrationError::Copy(name));
            };
            let text = std::str::from_utf8(body).map_err(|_| MigrationError::Copy(name))?;
            let prefix = lexical_document(text);
            let cjk = super::cjk::document(&prefix);
            values.extend([prefix, cjk.grams, cjk.text, cjk.exact].map(Cell::Text));
        }
        let args = values
            .into_iter()
            .zip(stmt.params())
            .map(|(value, ty)| bind(value, ty, name))
            .collect::<MigrationResult<Vec<_>>>()?;
        let params = args
            .iter()
            .map(|argument| argument.as_ref())
            .collect::<Vec<_>>();
        self.transaction
            .execute(stmt, &params)
            .map_err(|_| MigrationError::Copy(name))?;
        Ok(())
    }

    pub(crate) fn verify_lexical_rows(&mut self, expected: usize) -> MigrationResult<()> {
        self.transaction
            .batch_execute(
                "ALTER TABLE items ENABLE TRIGGER USER; ALTER TABLE proposals ENABLE TRIGGER USER;",
            )
            .map_err(|_| MigrationError::Target)?;
        verify_lexical_rows(self.transaction, expected)
    }

    pub(crate) fn finish_sequences(&mut self, index: i64, delta: i64) -> MigrationResult<i64> {
        set_sequences(self.transaction, index, delta)?;
        Ok(self
            .transaction
            .query_one(
                "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM index_sequence",
                &[],
            )
            .map_err(|_| MigrationError::Verify("index_sequence"))?
            .get(0))
    }

    pub(crate) fn target_manifest(&mut self, table: &Table) -> MigrationResult<TableManifest> {
        let name = table.name;
        let target = &mut self.transaction;
        let projection = if name == "vectors" {
            "namespace_id,dimensions,item_id,content_sha256,embedding::real[]"
        } else if name == "arev_descriptor_vectors" {
            "namespace_id,descriptor_sha256,vector::real[]"
        } else {
            table.columns
        };
        let query = format!("SELECT {projection} FROM {name}");
        // Stream values using a transaction-bound portal; keep only 32-byte row hashes.
        let statement = target
            .prepare(&query)
            .map_err(|_| MigrationError::Verify(name))?;
        let portal = target
            .bind(&statement, &[])
            .map_err(|_| MigrationError::Verify(name))?;
        let mut hashes = Vec::new();
        loop {
            let rows = target
                .query_portal(&portal, 32)
                .map_err(|_| MigrationError::Verify(name))?;
            if rows.is_empty() {
                break;
            }
            for row in rows {
                let values = (0..row.len())
                    .map(|i| decode(&row, i, name))
                    .collect::<MigrationResult<Vec<_>>>()?;
                hashes.push(row_hash(&values));
            }
        }
        Ok(manifest(name, hashes))
    }
}

fn decode(row: &::postgres::Row, column: usize, table: &'static str) -> MigrationResult<Cell> {
    let error = |_| MigrationError::Verify(table);
    macro_rules! cell {
        ($ty:ty, $transform:expr) => {
            row.try_get::<_, Option<$ty>>(column)
                .map_err(error)?
                .map_or(Cell::Null, $transform)
        };
    }
    Ok(match *row.columns()[column].type_() {
        Type::INT8 => cell!(i64, Cell::Integer),
        Type::INT4 => cell!(i32, |value| Cell::Integer(i64::from(value))),
        Type::BOOL => cell!(bool, |value| Cell::Integer(i64::from(value))),
        Type::TEXT => cell!(String, Cell::Text),
        Type::BYTEA => cell!(Vec<u8>, Cell::Bytes),
        Type::FLOAT4_ARRAY => cell!(Vec<f32>, |values| Cell::Bytes(
            values.into_iter().flat_map(f32::to_le_bytes).collect()
        )),
        _ => return Err(MigrationError::Verify(table)),
    })
}

fn bind(cell: Cell, ty: &Type, table: &'static str) -> MigrationResult<Box<dyn ToSql + Sync>> {
    macro_rules! arg {
        ($value:expr) => {
            Ok(Box::new($value))
        };
    }
    let mismatch = || MigrationError::Copy(table);
    match (cell, ty.clone()) {
        (Cell::Null, Type::TEXT) => arg!(None::<String>),
        (Cell::Null, Type::INT8) => arg!(None::<i64>),
        (Cell::Null, Type::INT4) => arg!(None::<i32>),
        (Cell::Null, Type::BYTEA) => arg!(None::<Vec<u8>>),
        (Cell::Integer(n), Type::INT8) => arg!(n),
        (Cell::Integer(n), Type::INT4) => arg!(i32::try_from(n).map_err(|_| mismatch())?),
        (Cell::Integer(n @ (0 | 1)), Type::BOOL) => arg!(n == 1),
        (Cell::Text(value), Type::TEXT) => arg!(value),
        (Cell::Bytes(value), Type::BYTEA) => arg!(value),
        (Cell::Bytes(value), Type::FLOAT4_ARRAY) => {
            let (chunks, extra) = value.as_chunks::<4>();
            if !extra.is_empty() {
                return Err(mismatch());
            }
            arg!(
                chunks
                    .iter()
                    .copied()
                    .map(f32::from_le_bytes)
                    .collect::<Vec<_>>()
            )
        }
        _ => Err(mismatch()),
    }
}
fn target_empty(target: &mut impl GenericClient, schema_name: &str) -> MigrationResult<()> {
    if !schema_exists(target, schema_name)? {
        return Ok(());
    }
    let schema = target
        .query_opt(
            &format!("SELECT version FROM {schema_name}.schema_version"),
            &[],
        )
        .map_err(|_| MigrationError::TargetSchema)?
        .ok_or(MigrationError::TargetSchema)?
        .get::<_, i32>(0);
    if schema != MIGRATIONS.len() as i32 {
        return Err(MigrationError::TargetSchema);
    }
    // The installed schema can contain data in tables that the source never had.
    // The migration version and writer lock each have an initialized metadata row.
    let tables = target
        .query(
            "SELECT pg_catalog.format('%I.%I', schemaname, tablename)
             FROM pg_catalog.pg_tables
             WHERE schemaname=$1 AND tablename NOT IN ('schema_version', 'index_writer')
             ORDER BY tablename",
            &[&schema_name],
        )
        .map_err(|_| MigrationError::TargetSchema)?;
    for table in tables {
        let qualified: &str = table.get(0);
        let occupied: bool = target
            .query_one(&format!("SELECT EXISTS(SELECT 1 FROM {qualified})"), &[])
            .map_err(|_| MigrationError::TargetSchema)?
            .get(0);
        if occupied {
            return Err(MigrationError::TargetNotEmpty);
        }
    }
    Ok(())
}

// Called only at the end of a successful verification. PostgreSQL sequences
// are not transactional; preserve their high-water marks after validating rows.
fn set_sequences(
    target: &mut Transaction<'_>,
    index_sequence: i64,
    delta_sequence: i64,
) -> MigrationResult<()> {
    target
        .query_one(
            "SELECT setval('index_sequence',greatest($1::bigint,1),$1>0)",
            &[&index_sequence],
        )
        .map_err(|_| MigrationError::Copy("index_sequence"))?;
    for (table, column) in [
        ("items", "id"),
        ("jobs", "id"),
        ("proposals", "id"),
        ("llm_usage", "id"),
        ("lineage_nodes", "id"),
        ("vault_takeovers", "id"),
        ("deltas", "sequence"),
    ] {
        let floor = if table == "deltas" { delta_sequence } else { 0 };
        let sql=format!("SELECT setval(pg_get_serial_sequence($1,$2),
            greatest(coalesce(max({column}),0),$3,1),greatest(coalesce(max({column}),0),$3)>0) FROM {table}");
        target
            .query_one(&sql, &[&table, &column, &floor])
            .map_err(|_| MigrationError::Copy("sequences"))?;
    }
    Ok(())
}

fn verify_lexical_rows(target: &mut Transaction<'_>, expected: usize) -> MigrationResult<()> {
    let indexed: i64 = target
        .query_one("SELECT count(document) FROM items", &[])
        .map_err(|_| MigrationError::Verify("lexical index"))?
        .get(0);
    if usize::try_from(indexed).ok() != Some(expected) {
        return Err(MigrationError::Verify("lexical index"));
    }
    Ok(())
}

fn schema_exists(target: &mut impl GenericClient, schema: &str) -> MigrationResult<bool> {
    Ok(target
        .query_one("SELECT to_regnamespace($1) IS NOT NULL", &[&schema])
        .map_err(|_| MigrationError::Target)?
        .get(0))
}

#[cfg(test)]
pub(crate) fn target_schema_exists(url: &str, schema: &str) -> MigrationResult<bool> {
    let mut client = inspect_target(url, schema, None).map_err(|_| MigrationError::Target)?;
    schema_exists(&mut client, schema)
}

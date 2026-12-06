//! Explicit, read-only SQLite snapshot migration to the PostgreSQL schema.

mod tables;

use std::{error::Error, fmt, path::Path};

use ::postgres::{
    GenericClient, Transaction,
    types::{ToSql, Type},
};
use rusqlite::{Connection, OpenFlags, types::ValueRef};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{PostgresStorageBackend, postgres};

const SQLITE_SCHEMA: u32 = 13;
const TARGET_SCHEMA: &str = "asrv";
const SECRET_LIMIT: u64 = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MigrationMode {
    DryRun,
    Confirm,
}

#[derive(Debug)]
pub enum MigrationError {
    Source,
    SourceSchema(u32),
    SourceChanged,
    Target,
    TargetSchema,
    TargetNotEmpty,
    OversizedNamespace,
    UnknownTable,
    Copy(&'static str),
    Verify(&'static str),
}

impl fmt::Display for MigrationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Source => f.write_str("The SQLite snapshot cannot be read. Check --from and use a consistent asrv database."),
            Self::SourceSchema(found) => write!(f, "Unsupported SQLite schema {found}. This migration requires schema {SQLITE_SCHEMA}; use the matching asrv release to upgrade or migrate the source."),
            Self::SourceChanged => f.write_str("The SQLite source changed during migration. Stop its writers, drop the target migration schema if it was initialized, and rerun."),
            Self::Target => f.write_str("The PostgreSQL target cannot be opened or committed. Check the endpoint, authentication, TLS and schema permissions before retrying."),
            Self::TargetSchema => f.write_str("The PostgreSQL target schema is incompatible. Use an empty target initialized by this asrv release."),
            Self::TargetNotEmpty => f.write_str("The PostgreSQL target contains asrv data. Choose a fresh database or drop the target migration schema before retrying."),
            Self::OversizedNamespace => f.write_str("A source embedding namespace exceeds PostgreSQL's 16000-dimension limit. Remove the oversized namespace from a staging copy or keep the SQLite driver."),
            Self::UnknownTable => f.write_str("The SQLite source has a table or revision state outside the migration contract. Use a matching asrv snapshot."),
            Self::Copy(table) => write!(f, "Could not copy canonical table {table}. The target is not cutover-ready; check source integrity, drop the target migration schema, and rerun."),
            Self::Verify(table) => write!(f, "Canonical count or SHA-256 differs for {table}. The target is not cutover-ready; drop the target migration schema and rerun."),
        }
    }
}
impl Error for MigrationError {}

type MigrationResult<T> = std::result::Result<T, MigrationError>;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationReport {
    pub source_schema: u32,
    pub target_schema: usize,
    pub cutover_ready: bool,
    pub dry_run: bool,
    pub tables: Vec<TableManifest>,
    pub skipped_stages: SkippedStages,
    pub skipped_shadow_rows: u64,
}

#[derive(Debug, Serialize, PartialEq, Eq)]
pub struct TableManifest {
    pub table: &'static str,
    pub rows: usize,
    pub sha256: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkippedStages {
    pub count: usize,
    pub namespace_ids: Vec<String>,
    pub next_step: &'static str,
}

enum Cell {
    Null,
    Integer(i64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Cell {
    fn sqlite(value: ValueRef<'_>) -> MigrationResult<Self> {
        match value {
            ValueRef::Null => Ok(Self::Null),
            ValueRef::Integer(value) => Ok(Self::Integer(value)),
            ValueRef::Text(value) => Ok(Self::Text(
                String::from_utf8(value.to_vec()).map_err(|_| MigrationError::Source)?,
            )),
            ValueRef::Blob(value) => Ok(Self::Bytes(value.to_vec())),
            ValueRef::Real(_) => Err(MigrationError::Source),
        }
    }

    fn postgres(
        row: &::postgres::Row,
        column: usize,
        table: &'static str,
    ) -> MigrationResult<Self> {
        let error = |_| MigrationError::Verify(table);
        macro_rules! cell {
            ($ty:ty, $transform:expr) => {
                row.try_get::<_, Option<$ty>>(column)
                    .map_err(error)?
                    .map_or(Self::Null, $transform)
            };
        }
        Ok(match *row.columns()[column].type_() {
            Type::INT8 => cell!(i64, Self::Integer),
            Type::INT4 => cell!(i32, |value| Self::Integer(i64::from(value))),
            Type::BOOL => cell!(bool, |value| Self::Integer(i64::from(value))),
            Type::TEXT => cell!(String, Self::Text),
            Type::BYTEA => cell!(Vec<u8>, Self::Bytes),
            Type::FLOAT4_ARRAY => cell!(Vec<f32>, |values| Self::Bytes(
                values.into_iter().flat_map(f32::to_le_bytes).collect()
            )),
            _ => return Err(MigrationError::Verify(table)),
        })
    }

    fn digest(&self, hash: &mut Sha256) {
        match self {
            Self::Null => hash.update([0]),
            Self::Integer(value) => {
                hash.update([1]);
                hash.update(value.to_le_bytes());
            }
            Self::Text(value) => {
                hash.update([2]);
                hash.update((value.len() as u64).to_le_bytes());
                hash.update(value.as_bytes());
            }
            Self::Bytes(value) => {
                hash.update([3]);
                hash.update((value.len() as u64).to_le_bytes());
                hash.update(value);
            }
        }
    }

    fn bind(self, ty: &Type, table: &'static str) -> MigrationResult<Box<dyn ToSql + Sync>> {
        macro_rules! arg {
            ($value:expr) => {
                Ok(Box::new($value))
            };
        }
        let mismatch = || MigrationError::Copy(table);
        match (self, ty.clone()) {
            (Self::Null, Type::TEXT) => arg!(None::<String>),
            (Self::Null, Type::INT8) => arg!(None::<i64>),
            (Self::Null, Type::INT4) => arg!(None::<i32>),
            (Self::Null, Type::BYTEA) => arg!(None::<Vec<u8>>),
            (Self::Integer(n), Type::INT8) => arg!(n),
            (Self::Integer(n), Type::INT4) => arg!(i32::try_from(n).map_err(|_| mismatch())?),
            (Self::Integer(n @ (0 | 1)), Type::BOOL) => arg!(n == 1),
            (Self::Text(value), Type::TEXT) => arg!(value),
            (Self::Bytes(value), Type::BYTEA) => arg!(value),
            (Self::Bytes(value), Type::FLOAT4_ARRAY) => {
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
}

fn row_hash(row: &[Cell]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update((row.len() as u64).to_le_bytes());
    for cell in row {
        cell.digest(&mut hash);
    }
    hash.finalize().into()
}

fn manifest(table: &'static str, mut rows: Vec<[u8; 32]>) -> TableManifest {
    rows.sort_unstable();
    let mut hash = Sha256::new();
    hash.update((rows.len() as u64).to_le_bytes());
    for row in &rows {
        hash.update(row);
    }
    TableManifest {
        table,
        rows: rows.len(),
        sha256: hex_hash(hash.finalize().as_ref()),
    }
}

fn hex_hash(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(text, "{byte:02x}").expect("write to String");
    }
    text
}

fn read_and_copy(
    source: &Connection,
    mut target: Option<&mut Transaction<'_>>,
    table: &tables::Table,
) -> MigrationResult<TableManifest> {
    let name = table.name;
    let fields = table.columns.split(',').count();
    let mut source_stmt = source
        .prepare(&format!("{} {}", tables::ITEM_IDS, table.from_sqlite))
        .map_err(|_| MigrationError::Copy(name))?;
    let mut rows = source_stmt
        .query([])
        .map_err(|_| MigrationError::Copy(name))?;
    let target_stmt = target
        .as_deref_mut()
        .map(|db| {
            let mut args: Vec<_> = (1..=fields).map(|i| format!("${i}")).collect();
            let mut cols = table.columns.to_owned();
            if name == "vectors" {
                args[4].push_str("::real[]::vector");
            }
            if name == "items" {
                cols.push_str(",document");
                args.push("to_tsvector('simple',$12)".into());
            }
            let clause = if table.identity {
                " OVERRIDING SYSTEM VALUE"
            } else {
                ""
            };
            db.prepare(&format!(
                "INSERT INTO {name}({cols}){clause} VALUES ({})",
                args.join(",")
            ))
            .map_err(|_| MigrationError::Copy(name))
        })
        .transpose()?;
    let mut hashes = Vec::new();
    while let Some(row) = rows.next().map_err(|_| MigrationError::Copy(name))? {
        let mut values = (0..fields)
            .map(|i| Cell::sqlite(row.get_ref(i).map_err(|_| MigrationError::Copy(name))?))
            .collect::<MigrationResult<Vec<_>>>()?;
        hashes.push(row_hash(&values));
        if let (Some(db), Some(stmt)) = (target.as_deref_mut(), &target_stmt) {
            if name == "items" {
                let Some(Cell::Bytes(body)) = values.last() else {
                    return Err(MigrationError::Copy(name));
                };
                let text = std::str::from_utf8(body).map_err(|_| MigrationError::Copy(name))?;
                values.push(Cell::Text(postgres::ingest::lexical_document(text)));
            }
            let args = values
                .into_iter()
                .zip(stmt.params())
                .map(|(value, ty)| value.bind(ty, name))
                .collect::<MigrationResult<Vec<_>>>()?;
            let params = args
                .iter()
                .map(|argument| argument.as_ref())
                .collect::<Vec<_>>();
            db.execute(stmt, &params)
                .map_err(|_| MigrationError::Copy(name))?;
        }
    }
    Ok(manifest(name, hashes))
}

fn target_manifest(
    target: &mut Transaction<'_>,
    table: &tables::Table,
) -> MigrationResult<TableManifest> {
    let name = table.name;
    let projection = table.pg_projection.unwrap_or(table.columns);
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
                .map(|i| Cell::postgres(&row, i, name))
                .collect::<MigrationResult<Vec<_>>>()?;
            hashes.push(row_hash(&values));
        }
    }
    Ok(manifest(name, hashes))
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

fn source_preflight(source: &Connection) -> MigrationResult<(SkippedStages, u64)> {
    let schema = asrv_index::schema_version(source).map_err(|_| MigrationError::Source)?;
    if schema != SQLITE_SCHEMA {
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
        if !tables::SOURCE_TABLES.contains(&name.as_str())
            && !matches!(name.as_str(), "sqlite_schema" | "adec_shadows")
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
        SkippedStages {
            count: namespace_ids.len(),
            namespace_ids,
            next_step: "Run asrv index rebuild --provider NAME after cutover for each skipped stage.",
        },
        skipped_shadow_rows,
    ))
}

fn target_empty(target: &mut impl GenericClient, schema_name: &str) -> MigrationResult<()> {
    let exists: bool = target
        .query_one("SELECT to_regnamespace($1) IS NOT NULL", &[&schema_name])
        .map_err(|_| MigrationError::Target)?
        .get(0);
    if !exists {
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
    if schema != postgres::MIGRATIONS.len() as i32 {
        return Err(MigrationError::TargetSchema);
    }
    for table in tables::TABLES {
        let occupied: bool = target
            .query_one(
                &format!("SELECT EXISTS(SELECT 1 FROM {schema_name}.{})", table.name),
                &[],
            )
            .map_err(|_| MigrationError::TargetSchema)?
            .get(0);
        if occupied {
            return Err(MigrationError::TargetNotEmpty);
        }
    }
    Ok(())
}

fn data_version(source: &Connection) -> MigrationResult<i64> {
    source
        .pragma_query_value(None, "data_version", |row| row.get(0))
        .map_err(|_| MigrationError::Source)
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

/// Use a disposable, dedicated target schema. Errors deliberately omit raw
/// database-driver errors, which can contain user-supplied connection values.
pub fn migrate_storage(
    source: &Path,
    url: &str,
    password: Option<&str>,
    mode: MigrationMode,
) -> MigrationResult<MigrationReport> {
    migrate_impl(source, url, password, TARGET_SCHEMA, mode, || {})
}

fn migrate_impl(
    source: &Path,
    url: &str,
    password: Option<&str>,
    target_schema: &str,
    mode: MigrationMode,
    after_copy: impl FnOnce(),
) -> MigrationResult<MigrationReport> {
    let source = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|_| MigrationError::Source)?;
    let version = data_version(&source)?;
    let snapshot = source
        .unchecked_transaction()
        .map_err(|_| MigrationError::Source)?;
    let (skipped_stages, skipped_shadow_rows) = source_preflight(&snapshot)?;
    let mut target = postgres::inspect_target(url, target_schema, password)
        .map_err(|_| MigrationError::Target)?;
    target_empty(&mut target, target_schema)?;
    drop(target);
    let mut report = MigrationReport {
        source_schema: SQLITE_SCHEMA,
        target_schema: postgres::MIGRATIONS.len(),
        cutover_ready: false,
        dry_run: mode == MigrationMode::DryRun,
        tables: Vec::new(),
        skipped_stages,
        skipped_shadow_rows,
    };
    let index_sequence: i64 = snapshot
        .query_row("SELECT seq FROM index_sequence WHERE id=1", [], |row| {
            row.get(0)
        })
        .map_err(|_| MigrationError::Source)?;
    let sequence_manifest = manifest(
        "index_sequence",
        vec![row_hash(&[Cell::Integer(index_sequence)])],
    );
    if mode == MigrationMode::DryRun {
        for table in tables::TABLES {
            report.tables.push(read_and_copy(&snapshot, None, table)?);
        }
        report.tables.push(sequence_manifest);
        return Ok(report);
    }
    let delta_sequence = snapshot
        .query_row(
            "SELECT coalesce(max(seq),0) FROM sqlite_sequence WHERE name='vector_deltas'",
            [],
            |row| row.get(0),
        )
        .map_err(|_| MigrationError::Source)?;
    let backend = PostgresStorageBackend::connect_with_password(url, target_schema, password)
        .map_err(|_| MigrationError::Target)?;
    backend.write(|target| {
        target_empty(target,target_schema)?;
        target.batch_execute("ALTER TABLE items DISABLE TRIGGER USER; ALTER TABLE proposals DISABLE TRIGGER USER;")
            .map_err(|_|MigrationError::Target)?;
        for table in tables::TABLES {
            let copied=read_and_copy(&snapshot,Some(target),table)?;
            let actual=target_manifest(target,table)?;
            if actual!=copied {return Err(MigrationError::Verify(table.name).into());}
            report.tables.push(copied);
        }
        target.batch_execute("ALTER TABLE items ENABLE TRIGGER USER; ALTER TABLE proposals ENABLE TRIGGER USER;")
            .map_err(|_|MigrationError::Target)?;
        let count=report.tables.iter().find(|table|table.table=="items").map_or(0,|table|table.rows);
        verify_lexical_rows(target,count)?;
        after_copy();
        snapshot.commit().map_err(|_|MigrationError::Source)?;
        if data_version(&source)?!=version {return Err(MigrationError::SourceChanged.into());}
        set_sequences(target,index_sequence,delta_sequence)?;
        let sequence: i64 = target.query_one(
            "SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM index_sequence",
            &[],
        ).map_err(|_| MigrationError::Verify("index_sequence"))?.get(0);
        if sequence_manifest != manifest("index_sequence", vec![row_hash(&[Cell::Integer(sequence)])]) {
            return Err(MigrationError::Verify("index_sequence").into());
        }
        report.tables.push(sequence_manifest);

        Ok(())
    }).map_err(|error| error.downcast::<MigrationError>().map_or(MigrationError::Target,|error|*error))?;
    report.cutover_ready = true;
    Ok(report)
}

pub fn read_password_file(path: &Path) -> MigrationResult<String> {
    use std::io::Read;

    let file = std::fs::File::open(path).map_err(|_| MigrationError::Target)?;
    if !file
        .metadata()
        .map_err(|_| MigrationError::Target)?
        .is_file()
    {
        return Err(MigrationError::Target);
    }
    let mut password = String::new();
    file.take(SECRET_LIMIT + 1)
        .read_to_string(&mut password)
        .map_err(|_| MigrationError::Target)?;
    let value = password.trim_end_matches(['\r', '\n']);
    if password.len() > SECRET_LIMIT as usize || value.is_empty() || value.contains('\0') {
        return Err(MigrationError::Target);
    }
    Ok(value.to_owned())
}

#[cfg(test)]
mod tests;

//! Explicit, read-only SQLite snapshot migration to the PostgreSQL schema.

use std::{error::Error, fmt, path::Path};

use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::{postgres::import, sqlite::export};

pub(crate) const SQLITE_SCHEMA: u32 = 16;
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
            Self::SourceSchema(found) => write!(f, "Unsupported SQLite schema {found}. This migration supports schemas 13, 14, 15 and {SQLITE_SCHEMA}; use the matching asrv release to upgrade or migrate the source."),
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

pub(crate) type MigrationResult<T> = std::result::Result<T, MigrationError>;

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

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkippedStages {
    pub count: usize,
    pub namespace_ids: Vec<String>,
    pub next_step: &'static str,
}

pub(crate) enum Cell {
    Null,
    Integer(i64),
    Text(String),
    Bytes(Vec<u8>),
}

impl Cell {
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
}

pub(crate) fn row_hash(row: &[Cell]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update((row.len() as u64).to_le_bytes());
    for cell in row {
        cell.digest(&mut hash);
    }
    hash.finalize().into()
}

pub(crate) fn manifest(table: &'static str, mut rows: Vec<[u8; 32]>) -> TableManifest {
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

#[derive(Clone, Copy)]
pub(crate) struct Table {
    pub name: &'static str,
    pub columns: &'static str,
    pub identity: bool,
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

pub(crate) fn migrate_impl(
    source: &Path,
    url: &str,
    password: Option<&str>,
    target_schema: &str,
    mode: MigrationMode,
    after_copy: impl FnOnce(),
) -> MigrationResult<MigrationReport> {
    export::with_snapshot(source, |snapshot| {
        let projections = snapshot.projections();
        let tables: Vec<_> = projections
            .iter()
            .map(|projection| projection.table)
            .collect();
        let target_version = import::check_empty(url, target_schema, password, &tables)?;
        let source_schema = snapshot.schema;
        let index_sequence = snapshot.index_sequence;
        let sequence_manifest = index_manifest(index_sequence);
        let skipped_stages = snapshot.skipped_stages.clone();
        let skipped_shadow_rows = snapshot.skipped_shadow_rows;
        let dry_run = mode == MigrationMode::DryRun;
        let mut manifests = Vec::new();
        if dry_run {
            for projection in &projections {
                let mut hashes = Vec::new();
                snapshot.read_rows(projection, |row| {
                    hashes.push(row_hash(&row));
                    Ok(())
                })?;
                manifests.push(manifest(projection.table.name, hashes));
            }
        } else {
            let delta_sequence = snapshot.delta_sequence()?;
            import::with_import(url, target_schema, password, &tables, |target| {
                for projection in &projections {
                    let table = &projection.table;
                    let statement = target.prepare_insert(table)?;
                    let mut hashes = Vec::new();
                    snapshot.read_rows(projection, |row| {
                        hashes.push(row_hash(&row));
                        target.insert(table, &statement, row)
                    })?;
                    let copied = manifest(table.name, hashes);
                    if target.target_manifest(table)? != copied {
                        return Err(MigrationError::Verify(table.name));
                    }
                    manifests.push(copied);
                }
                let count = manifests
                    .iter()
                    .find(|table| table.table == "items")
                    .map_or(0, |table| table.rows);
                target.verify_lexical_rows(count)?;
                after_copy();
                snapshot.finish()?;
                let actual = target.finish_sequences(index_sequence, delta_sequence)?;
                if sequence_manifest != index_manifest(actual) {
                    return Err(MigrationError::Verify("index_sequence"));
                }
                Ok(())
            })?;
        }
        manifests.push(sequence_manifest);
        Ok(MigrationReport {
            source_schema,
            target_schema: target_version,
            cutover_ready: !dry_run,
            dry_run,
            tables: manifests,
            skipped_stages,
            skipped_shadow_rows,
        })
    })
}

fn index_manifest(sequence: i64) -> TableManifest {
    manifest("index_sequence", vec![row_hash(&[Cell::Integer(sequence)])])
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

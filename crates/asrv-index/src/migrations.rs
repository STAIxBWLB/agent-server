use rusqlite::{Connection, Error, Result, TransactionBehavior};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchemaTooNew {
    pub found: u32,
    pub supported: u32,
}

impl SchemaTooNew {
    pub const NEXT: &str = "Run a newer asrv binary that supports the database schema.";
}

impl std::fmt::Display for SchemaTooNew {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "asrv binary older than data: database schema {} exceeds supported schema {}",
            self.found, self.supported
        )
    }
}

impl std::error::Error for SchemaTooNew {}

#[derive(Debug)]
pub enum MigrationError {
    Sqlite(Error),
    SchemaTooNew(SchemaTooNew),
}

impl From<Error> for MigrationError {
    fn from(error: Error) -> Self {
        Self::Sqlite(error)
    }
}

impl From<SchemaTooNew> for MigrationError {
    fn from(error: SchemaTooNew) -> Self {
        Self::SchemaTooNew(error)
    }
}

impl std::fmt::Display for MigrationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sqlite(error) => error.fmt(formatter),
            Self::SchemaTooNew(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for MigrationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Sqlite(error) => error,
            Self::SchemaTooNew(error) => error,
        })
    }
}

pub fn schema_version(db: &Connection) -> Result<u32> {
    db.pragma_query_value(None, "user_version", |row| row.get(0))
}

pub(crate) fn check_schema_version(
    found: u32,
    supported: u32,
) -> std::result::Result<(), SchemaTooNew> {
    if found > supported {
        return Err(SchemaTooNew { found, supported });
    }
    Ok(())
}

/// Apply the ordered list as one transaction, locking before reading its cursor.
pub fn migrate(
    db: &mut Connection,
    migrations: &[&str],
) -> std::result::Result<(), MigrationError> {
    let latest = u32::try_from(migrations.len()).map_err(|_| Error::InvalidQuery)?;
    // Refuse a known newer schema without requesting a writer lock.
    check_schema_version(schema_version(db)?, latest)?;
    let transaction = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version = schema_version(&transaction)?;
    check_schema_version(version, latest)?;
    if version < latest {
        crate::cjk::register_backfill(&transaction)?;
        for sql in &migrations[version as usize..] {
            transaction.execute_batch(sql)?;
        }
        transaction.pragma_update(None, "user_version", latest)?;
    }
    transaction.commit()?;
    Ok(())
}

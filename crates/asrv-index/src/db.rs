use std::{path::Path, time::Duration};

use rusqlite::{Connection, Error, Result};

use crate::{MigrationError, migrate};

pub fn open(path: &Path) -> Result<Connection> {
    let db = connect(path)?;
    configure_wal(&db)?;
    Ok(db)
}

/// Check and migrate the schema before setting persistent journal mode.
pub fn open_with_migrations(
    path: &Path,
    migrations: &[&str],
) -> std::result::Result<Connection, MigrationError> {
    let mut db = connect(path)?;
    migrate(&mut db, migrations)?;
    configure_wal(&db)?;
    Ok(db)
}

fn connect(path: &Path) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.pragma_update(None, "foreign_keys", "ON")?;
    Ok(db)
}

fn configure_wal(db: &Connection) -> Result<()> {
    let journal: String = db.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal.eq_ignore_ascii_case("wal") {
        return Err(Error::InvalidQuery);
    }
    db.pragma_update(None, "synchronous", "NORMAL")
}

use std::{path::Path, time::Duration};

use rusqlite::{Connection, Error, Result};

pub fn open(path: &Path) -> Result<Connection> {
    let db = Connection::open(path)?;
    db.busy_timeout(Duration::from_secs(5))?;
    db.pragma_update(None, "foreign_keys", "ON")?;
    let journal: String = db.query_row("PRAGMA journal_mode = WAL", [], |row| row.get(0))?;
    if !journal.eq_ignore_ascii_case("wal") {
        return Err(Error::InvalidQuery);
    }
    db.pragma_update(None, "synchronous", "NORMAL")?;
    Ok(db)
}

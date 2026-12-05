use std::{error::Error, path::Path, time::Duration};

use rusqlite::{Connection, OpenFlags, backup::Backup};
use tempfile::NamedTempFile;

use crate::{migrations::check_schema_version, schema_version};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

/// Write an online snapshot and publish it atomically without replacing an existing file.
pub fn backup(db: &Connection, destination: &Path) -> Result<()> {
    snapshot(db, destination, None)
}

/// Snapshot a database without migrating it or changing its journal settings.
pub fn backup_read_only(source: &Path, destination: &Path, supported: u32) -> Result<()> {
    let db = Connection::open_with_flags(source, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.busy_timeout(Duration::from_secs(5))?;
    check_schema_version(schema_version(&db)?, supported)?;
    snapshot(&db, destination, Some(supported))
}

fn snapshot(db: &Connection, destination: &Path, supported: Option<u32>) -> Result<()> {
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty());
    let snapshot = NamedTempFile::new_in(parent.unwrap_or_else(|| Path::new(".")))?;
    {
        let mut copy = Connection::open(snapshot.path())?;
        {
            let backup = Backup::new(db, &mut copy)?;
            backup.run_to_completion(128, Duration::from_millis(10), None)?;
        }
        // A concurrent upgrade could commit after we checked the live source.
        // Validate the exact point-in-time copy before publishing it.
        if let Some(supported) = supported {
            check_schema_version(schema_version(&copy)?, supported)?;
        }
        let journal: String =
            copy.query_row("PRAGMA journal_mode = DELETE", [], |row| row.get(0))?;
        if !journal.eq_ignore_ascii_case("delete") {
            return Err(rusqlite::Error::InvalidQuery.into());
        }
    }
    snapshot.as_file().sync_all()?;
    snapshot.persist_noclobber(destination)?;
    Ok(())
}

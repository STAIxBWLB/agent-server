use std::{error::Error, path::Path, time::Duration};

use rusqlite::{Connection, backup::Backup};
use tempfile::NamedTempFile;

/// Write an online snapshot and publish it atomically without replacing an existing file.
pub fn backup(db: &Connection, destination: &Path) -> Result<(), Box<dyn Error + Send + Sync>> {
    let parent = destination
        .parent()
        .filter(|path| !path.as_os_str().is_empty());
    let snapshot = NamedTempFile::new_in(parent.unwrap_or_else(|| Path::new(".")))?;
    {
        let mut copy = Connection::open(snapshot.path())?;
        let backup = Backup::new(db, &mut copy)?;
        backup.run_to_completion(128, Duration::from_millis(10), None)?;
    }
    snapshot.as_file().sync_all()?;
    snapshot.persist_noclobber(destination)?;
    Ok(())
}

use rusqlite::{Connection, Error, Result, TransactionBehavior};

pub fn schema_version(db: &Connection) -> Result<u32> {
    db.pragma_query_value(None, "user_version", |row| row.get(0))
}

/// Apply the ordered list as one transaction, locking before reading its cursor.
pub fn migrate(db: &mut Connection, migrations: &[&str]) -> Result<()> {
    let transaction = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let version = schema_version(&transaction)? as usize;
    let pending = migrations.get(version..).ok_or(Error::InvalidQuery)?;
    for sql in pending {
        transaction.execute_batch(sql)?;
    }
    let version = u32::try_from(migrations.len()).map_err(|_| Error::InvalidQuery)?;
    transaction.pragma_update(None, "user_version", version)?;
    transaction.commit()
}

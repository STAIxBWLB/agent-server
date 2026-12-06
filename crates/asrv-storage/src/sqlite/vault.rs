use rusqlite::{OptionalExtension, Transaction, params};

use crate::{Result, VaultOwnershipError, VaultTakeover};

pub(super) const SCHEMA: &str = "
CREATE TABLE vault_owners (vault_id TEXT PRIMARY KEY NOT NULL, machine_id TEXT) STRICT;
CREATE TABLE vault_takeovers (
    id INTEGER PRIMARY KEY,
    vault_id TEXT NOT NULL REFERENCES vault_owners(vault_id),
    previous_machine_id TEXT,
    machine_id TEXT NOT NULL,
    changed_at INTEGER NOT NULL
) STRICT;
INSERT INTO vault_owners
SELECT vault_id, CASE WHEN count(*)=1 THEN min(machine_id) END
FROM (
    SELECT vault_id,machine_id FROM vmem_notes
    UNION SELECT scope_id,machine_id FROM cursors WHERE stream='vmem'
)
GROUP BY vault_id;
";

fn owner(tx: &Transaction<'_>, vault: &str) -> Result<Option<Option<String>>> {
    Ok(tx
        .query_row(
            "SELECT machine_id FROM vault_owners WHERE vault_id=?1",
            [vault],
            |row| row.get(0),
        )
        .optional()?)
}

pub(super) fn authorize(tx: &Transaction<'_>, vault: &str, machine: &str) -> Result<()> {
    Ok(VaultOwnershipError::authorizes(owner(tx, vault)?, machine)?)
}

pub(super) fn claim_for_push(tx: &Transaction<'_>, vault: &str, machine: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO vault_owners VALUES (?1,?2) ON CONFLICT(vault_id) DO NOTHING",
        params![vault, machine],
    )?;
    authorize(tx, vault, machine)
}

pub(super) fn takeover(
    tx: &Transaction<'_>,
    vault: &str,
    machine: &str,
    now: i64,
) -> Result<VaultTakeover> {
    let previous_machine_id = owner(tx, vault)?.ok_or(VaultOwnershipError::Unclaimed)?;
    if previous_machine_id.as_deref() != Some(machine) {
        tx.execute(
            "UPDATE vault_owners SET machine_id=?2 WHERE vault_id=?1",
            params![vault, machine],
        )?;
    }
    tx.execute("INSERT INTO vault_takeovers(vault_id,previous_machine_id,machine_id,changed_at) VALUES (?1,?2,?3,?4)",
        params![vault,previous_machine_id,machine,now])?;
    Ok(VaultTakeover {
        vault_id: vault.into(),
        previous_machine_id,
        machine_id: machine.into(),
        changed_at: now,
    })
}

#[cfg(test)]
mod tests {
    use crate::{SqliteStorageBackend, sqlite::MIGRATIONS};

    #[test]
    fn backfills_single_vault_and_quarantines_mixed_rows_and_cursors() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut db = asrv_index::open(&dir.path().join("server.db")).unwrap();
            asrv_index::migrate(&mut db, &MIGRATIONS[..MIGRATIONS.len() - 1]).unwrap();
            for vault in ["mixed", "single"] {
                let key = crate::ItemKey {
                    scope: crate::ItemScope::Vmem,
                    scope_id: vault.into(),
                    item_id: "note".into(),
                };
                asrv_index::HybridIndex::new(&mut db)
                    .upsert_items(&[crate::IndexItem {
                        key: &key,
                        machine_id: "legacy",
                        session_id: None,
                        content_sha256: &"a".repeat(64),
                        body: "fixture",
                        privacy_tier: crate::PrivacyTier::Standard,
                    }])
                    .unwrap();
            }
            db.execute("INSERT INTO machines VALUES ('other',100)", [])
                .unwrap();
            db.execute(
                "INSERT INTO cursors VALUES ('other','vmem','mixed',?1)",
                [1_u64.to_be_bytes().as_slice()],
            )
            .unwrap();
        }
        let storage = SqliteStorageBackend::open(dir.path()).unwrap();
        crate::legacy_vault::migrated_vaults(&storage);
        let db = storage.lock().unwrap();
        let audit: (Option<String>,String,i64) = db.query_row(
            "SELECT previous_machine_id,machine_id,changed_at FROM vault_takeovers WHERE vault_id='mixed'",[],
            |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).unwrap();
        assert_eq!(audit, (None, "other".into(), 101));
    }
}

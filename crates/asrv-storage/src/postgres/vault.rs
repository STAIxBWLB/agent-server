use super::*;

fn owner(tx: &mut Transaction<'_>, vault: &str) -> Result<Option<Option<String>>> {
    Ok(tx
        .query_opt(
            "SELECT machine_id FROM vault_owners WHERE vault_id=$1",
            &[&vault],
        )?
        .map(|row| row.get(0)))
}

pub(super) fn authorize(tx: &mut Transaction<'_>, vault: &str, machine: &str) -> Result<()> {
    Ok(VaultOwnershipError::authorizes(owner(tx, vault)?, machine)?)
}

pub(super) fn claim_for_push(tx: &mut Transaction<'_>, vault: &str, machine: &str) -> Result<()> {
    tx.execute(
        "INSERT INTO vault_owners VALUES ($1,$2) ON CONFLICT(vault_id) DO NOTHING",
        &[&vault, &machine],
    )?;
    authorize(tx, vault, machine)
}

pub(super) fn takeover(
    tx: &mut Transaction<'_>,
    vault: &str,
    machine: &str,
    now: i64,
) -> Result<VaultTakeover> {
    let previous_machine_id = owner(tx, vault)?.ok_or(VaultOwnershipError::Unclaimed)?;
    if previous_machine_id.as_deref() != Some(machine) {
        tx.execute(
            "UPDATE vault_owners SET machine_id=$2 WHERE vault_id=$1",
            &[&vault, &machine],
        )?;
    }
    tx.execute("INSERT INTO vault_takeovers(vault_id,previous_machine_id,machine_id,changed_at) VALUES ($1,$2,$3,$4)",
        &[&vault,&previous_machine_id,&machine,&now])?;
    Ok(VaultTakeover {
        vault_id: vault.into(),
        previous_machine_id,
        machine_id: machine.into(),
        changed_at: now,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn backfills_single_vault_and_quarantines_mixed_rows_and_cursors() {
        let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let hash = format!(
            "{:x}",
            Sha256::digest(dir.path().as_os_str().as_encoded_bytes())
        );
        let schema = format!("asrv_test_{}", &hash[..24]);
        let config = connection_config(&url, &schema, None).unwrap();
        let tls = MakeTlsConnector::new(native_tls::TlsConnector::new().unwrap());
        let mut db = config.connect(tls).unwrap();
        let mut tx = db.transaction().unwrap();
        tx.query_one("SELECT pg_advisory_xact_lock(137817231)", &[])
            .unwrap();
        tx.batch_execute(&format!("CREATE SCHEMA {schema}; CREATE TABLE {schema}.schema_version(version integer NOT NULL); INSERT INTO {schema}.schema_version VALUES (2); CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;")).unwrap();
        for sql in &MIGRATIONS[..2] {
            tx.batch_execute(sql).unwrap();
        }
        for vault in ["mixed", "single"] {
            tx.execute(
                "INSERT INTO items(kind,scope_id,item_id,machine_id,content_sha256,privacy_tier,body,document)
                 VALUES ('vmem',$1,'note','legacy',$2,'standard',$3,to_tsvector('simple','fixture'))",
                &[&vault,&"a".repeat(64),&&b"fixture"[..]],
            ).unwrap();
        }
        tx.execute("INSERT INTO machines VALUES ('other',100)", &[])
            .unwrap();
        tx.execute(
            "INSERT INTO cursors VALUES ('other','vmem','mixed',$1)",
            &[&1_u64.to_be_bytes().as_slice()],
        )
        .unwrap();
        tx.commit().unwrap();
        let storage = PostgresStorageBackend::connect(&url, &schema).unwrap();
        crate::legacy_vault::migrated_vaults(&storage);
        let audit=storage.client().unwrap().query_one(
            "SELECT previous_machine_id,machine_id,changed_at FROM vault_takeovers WHERE vault_id='mixed'",&[],
        ).unwrap();
        assert_eq!(audit.get::<_, Option<String>>(0), None);
        assert_eq!(audit.get::<_, String>(1), "other");
        assert_eq!(audit.get::<_, i64>(2), 101);
    }
}

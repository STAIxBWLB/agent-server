//! Behavioural assertions shared by the SQLite and PostgreSQL migration fixtures.

use crate::{
    IndexDelete, ProposalTarget, SearchFilter, StorageBackend, VaultOwnershipError, VmemIngest,
};

pub(crate) fn migrated_vaults(storage: &dyn StorageBackend) {
    let request = IndexDelete {
        target: ProposalTarget::Vmem,
        scope: "mixed".into(),
        item_id: Some("note".into()),
    };
    let bundle = |vault_id, machine_id| VmemIngest {
        machine_id,
        vault_id,
        revision: 2,
        fingerprint: [2; 32],
        items: &[],
        manifest: None,
        remove: &[],
    };
    assert_eq!(
        storage
            .lexical_search("fixture", SearchFilter::default(), 10)
            .unwrap()
            .len(),
        2
    );
    let failure = storage
        .ingest_vmem(bundle("mixed", "legacy"), 100)
        .err()
        .unwrap();
    assert_eq!(
        failure.downcast_ref(),
        Some(&VaultOwnershipError::Quarantined)
    );
    let failure = storage
        .delete_vault_as_machine(&request, "legacy")
        .unwrap_err();
    assert_eq!(
        failure.downcast_ref(),
        Some(&VaultOwnershipError::Quarantined)
    );
    let failure = storage
        .ingest_vmem(bundle("single", "other"), 100)
        .err()
        .unwrap();
    assert_eq!(
        failure.downcast_ref(),
        Some(&VaultOwnershipError::WrongMachine)
    );
    storage
        .ingest_vmem(bundle("single", "legacy"), 100)
        .unwrap();
    let audit = storage.take_over_vault("mixed", "other", 101).unwrap();
    assert_eq!(audit.previous_machine_id, None);
    assert_eq!(audit.machine_id, "other");
    assert_eq!(audit.changed_at, 101);
    assert_eq!(
        storage.delete_vault_as_machine(&request, "other").unwrap(),
        1
    );
}

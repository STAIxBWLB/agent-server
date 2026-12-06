use asrv_storage::{MachineMeta, SqliteStorageBackend, StorageBackend};
use tempfile::tempdir;

#[test]
fn backs_up_live_database_and_refuses_overwrite() {
    let source = tempdir().unwrap();
    let snapshot = tempdir().unwrap();
    let storage = SqliteStorageBackend::open(source.path()).unwrap();
    let schema_version = storage.ping().unwrap();
    storage
        .upsert_machine(MachineMeta {
            machine_id: "machine",
            last_seen_at: 100,
        })
        .unwrap();
    storage
        .advance_cursor("machine", "events", "a", u64::MAX)
        .unwrap();
    let destination = snapshot.path().join("server.db");
    storage.backup(&destination).unwrap();
    assert!(storage.backup(&destination).is_err());
    let restored = SqliteStorageBackend::open(snapshot.path()).unwrap();
    assert_eq!(restored.ping().unwrap(), schema_version);
    assert_eq!(restored.stats().unwrap().machine_count, 1);
    assert_eq!(
        restored.get_cursor("machine", "events", "a").unwrap(),
        Some(u64::MAX)
    );
}

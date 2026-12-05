use std::{path::Path, time::Duration};

use asrv_storage::{JobErrorClass, MachineMeta, NewJob, SqliteStorageBackend, StorageBackend};
use tempfile::tempdir;

const LEASE: Duration = Duration::from_secs(10);

fn enqueue(storage: &SqliteStorageBackend, max_attempts: u32) -> i64 {
    storage
        .enqueue_job(
            NewJob {
                dedupe_key: "test-key",
                kind: "test-job",
                max_attempts,
            },
            100,
        )
        .unwrap()
}

#[test]
fn deduplicates_jobs_and_fences_expired_leases_across_reopen() {
    let data = tempdir().unwrap();
    let storage = SqliteStorageBackend::open(data.path()).unwrap();
    let id = enqueue(&storage, 2);
    assert_eq!(enqueue(&storage, 2), id);
    assert_eq!(storage.stats().unwrap().jobs.queued, 1);
    let abandoned = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert_eq!(abandoned.id, id);
    drop(storage);

    let resumed = SqliteStorageBackend::open(data.path()).unwrap();
    assert!(resumed.lease_next_job(109, LEASE).unwrap().is_none());
    let recovered = resumed.lease_next_job(110, LEASE).unwrap().unwrap();
    assert_eq!(recovered.id, id);
    assert_eq!(recovered.attempt, 2);
    assert!(!resumed.complete_job(&abandoned, 110).unwrap());
    assert!(
        !resumed
            .fail_job(&abandoned, 110, JobErrorClass::Transient)
            .unwrap()
    );
    assert!(
        resumed
            .fail_job(&recovered, 111, JobErrorClass::UnsupportedKind)
            .unwrap()
    );
    assert_eq!(resumed.stats().unwrap().jobs.dead_letter, 1);
    let dead = resumed.list_dead_letter_jobs(1).unwrap().pop().unwrap();
    assert_eq!(dead.id, id);
    assert_eq!(dead.attempts, 2);
    assert_eq!(dead.error, JobErrorClass::UnsupportedKind);
    assert_eq!(enqueue(&resumed, 2), id);
    assert!(resumed.lease_next_job(200, LEASE).unwrap().is_none());
}

#[test]
fn retries_failed_jobs_and_dead_letters_exhausted_crash_leases() {
    let data = tempdir().unwrap();
    let storage = SqliteStorageBackend::open(data.path()).unwrap();
    let id = enqueue(&storage, 2);
    let first_attempt = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert!(
        storage
            .fail_job(&first_attempt, 100, JobErrorClass::Transient)
            .unwrap()
    );
    assert_eq!(storage.stats().unwrap().jobs.failed, 1);
    assert!(storage.lease_next_job(101, LEASE).unwrap().is_none());
    let final_attempt = storage.lease_next_job(102, LEASE).unwrap().unwrap();
    assert_eq!(final_attempt.id, id);
    assert!(!storage.complete_job(&final_attempt, 112).unwrap());
    assert!(storage.lease_next_job(112, LEASE).unwrap().is_none());
    let dead = storage.list_dead_letter_jobs(1).unwrap().pop().unwrap();
    assert_eq!(dead.error, JobErrorClass::LeaseExpired);
}

#[test]
fn advances_scoped_cursors_monotonically_and_backs_up_live_database() {
    let source = tempdir().unwrap();
    let snapshot = tempdir().unwrap();
    let storage = SqliteStorageBackend::open(source.path()).unwrap();
    assert_eq!(storage.ping().unwrap(), 10);
    assert!(storage.advance_cursor("machine", "events", "a", 7).is_err());
    storage
        .upsert_machine(MachineMeta {
            machine_id: "machine",
            last_seen_at: 100,
        })
        .unwrap();
    let cursor =
        |db: &dyn StorageBackend, scope| db.get_cursor("machine", "events", scope).unwrap();
    assert_eq!(cursor(&storage, "a"), None);
    for value in [7, u64::MAX, 6] {
        storage
            .advance_cursor("machine", "events", "a", value)
            .unwrap();
    }
    assert_eq!(cursor(&storage, "a"), Some(u64::MAX));
    assert_eq!(cursor(&storage, "b"), None);

    let destination = snapshot.path().join(Path::new("server.db"));
    storage.backup(&destination).unwrap();
    assert!(storage.backup(&destination).is_err());
    let restored = SqliteStorageBackend::open(snapshot.path()).unwrap();
    assert_eq!(restored.stats().unwrap().machine_count, 1);
    assert_eq!(cursor(&restored, "a"), Some(u64::MAX));
}

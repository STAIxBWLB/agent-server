use asrv_storage::{AhubConflict, AhubCursorAdvance, AhubEvent, AhubIngest, StorageBackend};
use tempfile::TempDir;

use crate::Factory;

const EPOCH: &str = "59e49638dfc77f63dfffdd05cbdd1119";
const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn event(offset: u64, sha: &'static str) -> AhubEvent<'static> {
    AhubEvent {
        epoch: EPOCH,
        offset,
        at: "2026-12-11T04:37:56.446Z",
        kind: "task",
        task_id: Some(7),
        turn_id: None,
        pii: offset == 0,
        private: false,
        content_sha256: sha,
        row: "{}",
    }
}

fn conflict(error: Box<dyn std::error::Error + Send + Sync>) -> AhubConflict {
    *error.downcast_ref::<AhubConflict>().expect("ahub conflict")
}

pub fn ahub_events_dedupe_and_cursor_advances_only_from_its_expected_value(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let source = "ahub:local:demo";
    assert_eq!(storage.ahub_cursor("m1", source).unwrap(), None);
    let events = [event(0, SHA_A), event(176, SHA_B)];
    let batch = |events, cursor| AhubIngest {
        machine_id: "m1",
        project_id: "local:demo",
        source,
        events,
        cursor,
    };
    let first = storage
        .ingest_ahub(
            &batch(
                &events,
                Some(AhubCursorAdvance {
                    expected: None,
                    next: "c1",
                }),
            ),
            1,
        )
        .unwrap();
    assert_eq!((first.uploaded, first.deduped), (2, 0));
    assert_eq!(
        storage.ahub_cursor("m1", source).unwrap().as_deref(),
        Some("c1")
    );

    // A replay without a cursor dedupes.
    let again = storage.ingest_ahub(&batch(&events, None), 2).unwrap();
    assert_eq!((again.uploaded, again.deduped), (0, 2));

    // A stale expected cursor moves nothing.
    let stale = storage
        .ingest_ahub(
            &batch(
                &events,
                Some(AhubCursorAdvance {
                    expected: None,
                    next: "c2",
                }),
            ),
            3,
        )
        .err()
        .unwrap();
    assert_eq!(conflict(stale), AhubConflict::Cursor);

    // A changed row at the same stream position is refused and leaves the cursor.
    let changed = [event(0, SHA_B)];
    let error = storage
        .ingest_ahub(
            &batch(
                &changed,
                Some(AhubCursorAdvance {
                    expected: Some("c1"),
                    next: "c2",
                }),
            ),
            4,
        )
        .err()
        .unwrap();
    assert_eq!(conflict(error), AhubConflict::Row);
    assert_eq!(
        storage.ahub_cursor("m1", source).unwrap().as_deref(),
        Some("c1")
    );

    // Bad attribution is refused before any write.
    let bad = [AhubEvent {
        epoch: "not-an-epoch",
        ..event(9, SHA_A)
    }];
    assert!(storage.ingest_ahub(&batch(&bad, None), 5).is_err());
    let other = AhubIngest {
        source: "ahub:other",
        ..batch(&events, None)
    };
    assert!(storage.ingest_ahub(&other, 5).is_err());
}

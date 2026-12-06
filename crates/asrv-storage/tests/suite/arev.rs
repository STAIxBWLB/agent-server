use asrv_storage::{
    ArevConflict, ArevCursorAdvance, ArevIngest, ArevResolution, ArevReview, StorageBackend,
};
use tempfile::TempDir;

use crate::Factory;

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn review(sha: &'static str) -> ArevReview<'static> {
    ArevReview {
        packet_id: "pkt-1",
        head_sha: "1111111111111111111111111111111111111111",
        record_id: "rec-1",
        pr: Some(7),
        verdict: "changes_requested",
        at: "2026-12-01T00:01:00.000Z",
        content_sha256: sha,
        row: "{}",
    }
}

fn resolution() -> ArevResolution<'static> {
    ArevResolution {
        finding_id: "bugs:off-by-one",
        head_sha: "2222222222222222222222222222222222222222",
        at: "2026-12-01T00:02:00.000Z",
        disposition: "fixed",
        pr: Some(7),
        content_sha256: SHA_A,
        row: "{}",
    }
}

fn conflict(error: Box<dyn std::error::Error + Send + Sync>) -> ArevConflict {
    *error.downcast_ref::<ArevConflict>().expect("arev conflict")
}

pub fn arev_rows_dedupe_and_cursor_advances_only_from_its_expected_value(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let source = "arev:example/demo";
    assert_eq!(storage.arev_cursor("m1", source).unwrap(), None);
    let reviews = [review(SHA_A)];
    let resolutions = [resolution()];
    let batch = |cursor| ArevIngest {
        machine_id: "m1",
        project_id: "example/demo",
        source,
        reviews: &reviews,
        resolutions: &resolutions,
        cursor,
    };
    let first = storage
        .ingest_arev(
            &batch(Some(ArevCursorAdvance {
                expected: None,
                next: "c1",
            })),
            10,
        )
        .unwrap();
    assert_eq!((first.uploaded, first.deduped), (2, 0));
    assert_eq!(
        storage.arev_cursor("m1", source).unwrap().as_deref(),
        Some("c1")
    );

    // A replay without a cursor is idempotent and leaves the cursor alone.
    let replay = storage.ingest_arev(&batch(None), 11).unwrap();
    assert_eq!((replay.uploaded, replay.deduped), (0, 2));
    assert_eq!(
        storage.arev_cursor("m1", source).unwrap().as_deref(),
        Some("c1")
    );

    // A stale expected cursor is fenced and writes nothing.
    let stale = storage
        .ingest_arev(
            &batch(Some(ArevCursorAdvance {
                expected: None,
                next: "c2",
            })),
            12,
        )
        .err()
        .expect("conflict");
    assert_eq!(conflict(stale), ArevConflict::Cursor);
    storage
        .ingest_arev(
            &batch(Some(ArevCursorAdvance {
                expected: Some("c1"),
                next: "c2",
            })),
            13,
        )
        .unwrap();
    assert_eq!(
        storage.arev_cursor("m1", source).unwrap().as_deref(),
        Some("c2")
    );
    // Cursors are per machine.
    assert_eq!(storage.arev_cursor("m2", source).unwrap(), None);

    // The same key with different content is a conflict, and the cursor does not move.
    let changed = [review(SHA_B)];
    let error = storage
        .ingest_arev(
            &ArevIngest {
                machine_id: "m1",
                project_id: "example/demo",
                source,
                reviews: &changed,
                resolutions: &[],
                cursor: Some(ArevCursorAdvance {
                    expected: Some("c2"),
                    next: "c3",
                }),
            },
            14,
        )
        .err()
        .expect("conflict");
    assert_eq!(conflict(error), ArevConflict::Row);
    assert_eq!(
        storage.arev_cursor("m1", source).unwrap().as_deref(),
        Some("c2")
    );

    // Rows require attribution and a source bound to the project.
    for (machine, project, source) in [
        (" ", "example/demo", "arev:example/demo"),
        ("m1", "example/demo", "arev:other"),
    ] {
        assert!(
            storage
                .ingest_arev(
                    &ArevIngest {
                        machine_id: machine,
                        project_id: project,
                        source,
                        reviews: &reviews,
                        resolutions: &[],
                        cursor: None,
                    },
                    15,
                )
                .is_err()
        );
    }
}

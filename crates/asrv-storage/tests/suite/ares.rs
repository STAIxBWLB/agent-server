use asrv_storage::{AresConflict, AresCursorAdvance, AresRow, AresSnapshot, StorageBackend};
use tempfile::TempDir;

use crate::Factory;

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const STUDY: &str = "fd755a3f-7f3a-4617-bf88-4cef7affdec6";
const SOURCE: &str = "ares-dir:0000000000000000000000000000000000000000000000000000000000000000";

fn row(row_type: &'static str, row_key: &'static str, sha: &'static str) -> AresRow<'static> {
    AresRow {
        row_type,
        row_key,
        private: false,
        content_sha256: sha,
        row: "{}",
    }
}

fn snapshot<'a>(
    rows: &'a [AresRow<'a>],
    expected: Option<&'a str>,
    next: &'a str,
) -> AresSnapshot<'a> {
    AresSnapshot {
        machine_id: "m1",
        study_id: STUDY,
        rows,
        cursor: Some(AresCursorAdvance {
            source: SOURCE,
            expected,
            next,
        }),
    }
}

pub fn ares_snapshots_replace_the_study_and_fence_the_cursor(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage: Box<dyn StorageBackend> = factory(&data);
    let first = [
        row("study", STUDY, SHA_A),
        row("claim", "cache-helps", SHA_A),
        row("claim", "cache-costs", SHA_A),
        row(
            "edge",
            "cache-helps|claim-reference|ref:ev:site-visit",
            SHA_A,
        ),
    ];
    let report = storage
        .ingest_ares(&snapshot(&first, None, "v1:3:a"), 10)
        .unwrap();
    assert_eq!((report.uploaded, report.deduped, report.removed), (4, 0, 0));
    assert_eq!(
        storage.ares_cursor("m1", SOURCE).unwrap().as_deref(),
        Some("v1:3:a")
    );

    // A second snapshot drops the removed claim and its edge and keeps the rest.
    let second = [
        row("study", STUDY, SHA_A),
        row("claim", "cache-costs", SHA_B),
        row(
            "edge",
            "cache-costs|claim-reference|ref:ev:site-visit",
            SHA_A,
        ),
    ];
    let report = storage
        .ingest_ares(&snapshot(&second, Some("v1:3:a"), "v1:4:b"), 11)
        .unwrap();
    assert_eq!((report.uploaded, report.deduped, report.removed), (2, 1, 2));
    let keys: Vec<(String, String)> = storage
        .ares_rows(STUDY)
        .unwrap()
        .into_iter()
        .map(|r| (r.row_type, r.row_key))
        .collect();
    assert_eq!(
        keys,
        [
            ("claim".into(), "cache-costs".into()),
            (
                "edge".into(),
                "cache-costs|claim-reference|ref:ev:site-visit".into()
            ),
            ("study".into(), STUDY.into()),
        ]
    );

    // A stale cursor is refused and changes nothing.
    let failure = storage
        .ingest_ares(&snapshot(&first, Some("v1:3:a"), "v1:5:c"), 12)
        .unwrap_err();
    assert_eq!(
        failure.downcast_ref::<AresConflict>(),
        Some(&AresConflict::Cursor)
    );
    assert_eq!(storage.ares_rows(STUDY).unwrap().len(), 3);

    // A snapshot without exactly one study row is invalid.
    let failure = storage
        .ingest_ares(&snapshot(&second[1..], Some("v1:4:b"), "v1:5:c"), 13)
        .unwrap_err();
    assert!(failure.downcast_ref::<asrv_storage::IndexError>().is_some());
}

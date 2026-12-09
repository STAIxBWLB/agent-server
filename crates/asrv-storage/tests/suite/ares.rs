use asrv_storage::{
    AresConflict, AresCursorAdvance, AresRow, AresSnapshot, LineageLookup, StorageBackend,
};
use tempfile::TempDir;

use crate::Factory;

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const CURSOR_A: &str = "v1:3:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const CURSOR_B: &str = "v1:4:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const STUDY: &str = "fd755a3f-7f3a-4617-bf88-4cef7affdec6";
const SOURCE: &str = "ares-dir:0000000000000000000000000000000000000000000000000000000000000000";

fn row(row_type: &'static str, row_key: &'static str, sha: &'static str) -> AresRow<'static> {
    AresRow {
        row_type,
        row_key,
        private: false,
        content_sha256: sha,
        row: match row_key {
            "cache-helps|claim-evidence|ev:field-notes" => {
                r#"{"from":"cache-helps","to":"ev:field-notes","kind":"claim-evidence"}"#
            }
            "cache-helps|claim-reference|ref:ev:site-visit" => {
                r#"{"from":"cache-helps","to":"ref:ev:site-visit","kind":"claim-reference"}"#
            }
            "cache-costs|claim-reference|ref:ev:site-visit" => {
                r#"{"from":"cache-costs","to":"ref:ev:site-visit","kind":"claim-reference"}"#
            }
            _ => "{}",
        },
    }
}

fn snapshot<'a>(
    rows: &'a [AresRow<'a>],
    expected: Option<&'a str>,
    next: &'a str,
    revision: i64,
) -> AresSnapshot<'a> {
    AresSnapshot {
        machine_id: "m1",
        study_id: STUDY,
        rows,
        cursor: AresCursorAdvance {
            source: SOURCE,
            expected,
            next,
            revision,
        },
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
        row("edge", "cache-helps|claim-evidence|ev:field-notes", SHA_A),
    ];
    let report = storage
        .ingest_ares(&snapshot(&first, None, CURSOR_A, 0), 10)
        .unwrap();
    assert_eq!((report.uploaded, report.deduped, report.removed), (5, 0, 0));
    assert_eq!(
        storage.ares_cursor("m1", SOURCE).unwrap(),
        Some((CURSOR_A.into(), 1))
    );

    let first_claim = format!("claim:{STUDY}:cache-helps");
    let direct_evidence_linked = || match storage.lineage(&first_claim, &[], &[]).unwrap() {
        LineageLookup::Found(graph) => graph
            .nodes
            .iter()
            .any(|node| node.reference == "ev:field-notes"),
        _ => false,
    };
    assert!(direct_evidence_linked());

    // A second snapshot drops the removed claim and its edges and keeps the rest.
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
        .ingest_ares(&snapshot(&second, Some(CURSOR_A), CURSOR_B, 1), 11)
        .unwrap();
    assert_eq!((report.uploaded, report.deduped, report.removed), (2, 1, 3));
    assert!(!direct_evidence_linked());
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
        .ingest_ares(&snapshot(&first, Some(CURSOR_A), CURSOR_B, 2), 12)
        .unwrap_err();
    assert_eq!(
        failure.downcast_ref::<AresConflict>(),
        Some(&AresConflict::Cursor)
    );
    assert_eq!(storage.ares_rows(STUDY).unwrap().len(), 3);

    let rows = storage.ares_rows(STUDY).unwrap();
    let claim = format!("claim:{STUDY}:cache-costs");
    let read_lineage = || {
        let LineageLookup::Found(graph) = storage.lineage(&claim, &[], &[]).unwrap() else {
            panic!("expected a lineage graph for the accepted claim");
        };
        (graph.nodes, graph.edges)
    };
    let lineage = read_lineage();
    assert_eq!(lineage.1.len(), 1);
    for (machine, source) in [("m2", SOURCE), ("m1", "other-source")] {
        let mut foreign = snapshot(&first, None, CURSOR_A, 0);
        foreign.machine_id = machine;
        foreign.cursor.source = source;
        let failure = storage.ingest_ares(&foreign, 13).unwrap_err();
        assert_eq!(
            failure.downcast_ref::<AresConflict>(),
            Some(&AresConflict::Ownership)
        );
        assert_eq!(storage.ares_cursor(machine, source).unwrap(), None);
        assert_eq!(storage.ares_rows(STUDY).unwrap(), rows);
        assert_eq!(read_lineage(), lineage);
    }
    assert_eq!(
        storage.ares_cursor("m1", SOURCE).unwrap(),
        Some((CURSOR_B.into(), 2))
    );

    // A same-cursor refresh advances the revision and fences older refreshes.
    storage
        .ingest_ares(&snapshot(&second, Some(CURSOR_B), CURSOR_B, 2), 14)
        .unwrap();
    let failure = storage
        .ingest_ares(&snapshot(&first, Some(CURSOR_B), CURSOR_B, 2), 15)
        .unwrap_err();
    assert_eq!(
        failure.downcast_ref::<AresConflict>(),
        Some(&AresConflict::Cursor)
    );
    assert_eq!(storage.ares_rows(STUDY).unwrap(), rows);
    assert_eq!(
        storage.ares_cursor("m1", SOURCE).unwrap(),
        Some((CURSOR_B.into(), 3))
    );

    // A snapshot without exactly one study row is invalid.
    let failure = storage
        .ingest_ares(&snapshot(&second[1..], Some(CURSOR_B), CURSOR_B, 2), 13)
        .unwrap_err();
    assert!(failure.downcast_ref::<asrv_storage::IndexError>().is_some());
    let transfer = storage.take_over_study(STUDY, "m2", 20).unwrap();
    assert_eq!(transfer.previous_machine_id, "m1");
    assert_eq!(transfer.machine_id, "m2");
    assert_eq!(transfer.changed_at, 20);
    assert_eq!(storage.ares_cursor("m1", SOURCE).unwrap(), None);
    assert_eq!(storage.ares_pending_revision(STUDY, "m1").unwrap(), None);
    assert_eq!(storage.ares_pending_revision(STUDY, "m2").unwrap(), Some(4));
    assert_eq!(storage.ares_rows(STUDY).unwrap(), rows);
    assert_eq!(read_lineage(), lineage);

    for (machine, revision, expected) in [
        ("m1", 3, AresConflict::Ownership),
        ("m3", 4, AresConflict::Ownership),
        ("m2", 0, AresConflict::Cursor),
    ] {
        let mut upload = snapshot(&first, None, CURSOR_A, revision);
        upload.machine_id = machine;
        assert_eq!(
            storage.ingest_ares(&upload, 21).unwrap_err().downcast_ref(),
            Some(&expected)
        );
        assert_eq!(storage.ares_rows(STUDY).unwrap(), rows);
    }

    let mut upload = snapshot(&first, None, CURSOR_A, 4);
    upload.machine_id = "m2";
    upload.cursor.source = "new-source";
    storage.ingest_ares(&upload, 22).unwrap();
    assert_eq!(
        storage.ares_cursor("m2", "new-source").unwrap(),
        Some((CURSOR_A.into(), 5))
    );
    assert_eq!(storage.ares_pending_revision(STUDY, "m2").unwrap(), None);
    assert!(
        storage
            .ares_rows(STUDY)
            .unwrap()
            .iter()
            .all(|r| r.machine_id == "m2")
    );
    assert_eq!(
        storage.ingest_ares(&upload, 23).unwrap_err().downcast_ref(),
        Some(&AresConflict::Cursor)
    );
}

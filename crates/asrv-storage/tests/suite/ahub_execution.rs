use asrv_storage::{
    AhubConflict, AhubCursorAdvance, AhubExecution, AhubExecutionIngest, IngestReport, Result,
    StorageBackend, ahub_execution_source,
};
use tempfile::TempDir;

use crate::Factory;

const EPOCH: &str = "59e49638dfc77f63dfffdd05cbdd1119";
const OTHER_EPOCH: &str = "0123456789abcdef0123456789abcdef";
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

/// `(row, machine_id)` of every stored execution, in key order.
pub type ExecutionsStored = fn(&TempDir) -> Vec<(String, String)>;

fn row(
    epoch: &'static str,
    offset: u64,
    attempt: &'static str,
    content: &'static str,
    row: &'static str,
) -> AhubExecution<'static> {
    AhubExecution {
        epoch,
        offset,
        attempt_sha256: attempt,
        content_sha256: content,
        row,
    }
}

fn ingest(
    db: &dyn StorageBackend,
    project: &str,
    machine: &str,
    rows: &[AhubExecution<'_>],
    cursor: Option<(Option<&str>, &str)>,
) -> Result<IngestReport> {
    db.ingest_ahub_executions(
        &AhubExecutionIngest {
            machine_id: machine,
            project_id: project,
            rows,
            cursor: cursor.map(|(expected, next)| AhubCursorAdvance { expected, next }),
        },
        100,
    )
}

fn counts(report: Result<IngestReport>) -> (usize, usize) {
    let report = report.unwrap();
    (report.uploaded, report.deduped)
}

fn conflict(result: Result<IngestReport>) -> AhubConflict {
    *result
        .err()
        .expect("expected a conflict")
        .downcast_ref::<AhubConflict>()
        .expect("ahub conflict")
}

pub fn ahub_executions_keep_the_original_on_every_identity_conflict(
    factory: Factory,
    stored: ExecutionsStored,
) {
    let data = TempDir::new().unwrap();
    let source = ahub_execution_source("demo");
    let original = [("first".to_owned(), "m1".to_owned())];
    {
        let db = factory(&data);
        let first = [row(EPOCH, 1, A, A, "first")];
        assert_eq!(
            counts(ingest(&*db, "demo", "m1", &first, Some((None, "c1")))),
            (1, 0)
        );
    }
    // Every case runs against a reopened store.
    let db = factory(&data);
    for (name, altered) in [
        ("altered body", row(EPOCH, 1, A, B, "altered")),
        ("another attempt here", row(EPOCH, 1, B, B, "altered")),
        ("attempt elsewhere", row(EPOCH, 2, A, B, "altered")),
        (
            "attempt in another epoch",
            row(OTHER_EPOCH, 1, A, A, "altered"),
        ),
    ] {
        // The new row ahead of the conflict is rolled back with it, and so is the cursor.
        let batch = [row(EPOCH, 9, B, B, "new"), altered];
        let batch = if name == "another attempt here" {
            &batch[1..]
        } else {
            &batch[..]
        };
        let result = ingest(&*db, "demo", "m1", batch, Some((Some("c1"), "c2")));
        assert!(matches!(conflict(result), AhubConflict::Row), "{name}");
        assert_eq!(stored(&data), original, "{name}");
        assert_eq!(
            db.ahub_cursor("m1", &source).unwrap().as_deref(),
            Some("c1"),
            "{name}"
        );
    }
    // The machine is attribution: a replay from another one keeps the first.
    let replay = [row(EPOCH, 1, A, A, "first")];
    assert_eq!(counts(ingest(&*db, "demo", "m2", &replay, None)), (0, 1));
    assert_eq!(stored(&data), original);
    // A stale cursor stores nothing.
    let fresh = [row(EPOCH, 2, B, B, "second")];
    for expected in [None, Some("c0")] {
        let result = ingest(&*db, "demo", "m1", &fresh, Some((expected, "c2")));
        assert!(matches!(conflict(result), AhubConflict::Cursor));
    }
    assert_eq!(stored(&data), original);
    // A new row and a replay share one batch, and the event cursor stays separate.
    let both = [row(EPOCH, 1, A, A, "first"), row(EPOCH, 2, B, B, "second")];
    assert_eq!(
        counts(ingest(&*db, "demo", "m1", &both, Some((Some("c1"), "c2")))),
        (1, 1)
    );
    assert_eq!(
        db.ahub_cursor("m1", &source).unwrap().as_deref(),
        Some("c2")
    );
    assert_eq!(db.ahub_cursor("m1", "ahub:demo").unwrap(), None);
    // Both identities are scoped to their project.
    let other = [row(EPOCH, 1, A, A, "first")];
    assert_eq!(counts(ingest(&*db, "other", "m1", &other, None)), (1, 0));
    assert_eq!(stored(&data).len(), 3);
}

pub fn ahub_executions_refuse_malformed_batches(factory: Factory, stored: ExecutionsStored) {
    let data = TempDir::new().unwrap();
    let db = factory(&data);
    for bad in [
        row("short", 1, A, A, "bad"),
        row(EPOCH, u64::MAX, A, A, "bad"),
        row(EPOCH, 1, "short", A, "bad"),
        row(EPOCH, 1, A, "short", "bad"),
    ] {
        assert!(ingest(&*db, "demo", "m1", &[bad], None).is_err());
    }
    let long = "c".repeat(513);
    for (expected, next) in [
        (None, ""),
        (None, "a/b"),
        (None, long.as_str()),
        (Some("a/b"), "c1"),
    ] {
        assert!(ingest(&*db, "demo", "m1", &[], Some((expected, next))).is_err());
    }
    let good = [row(EPOCH, 1, A, A, "bad")];
    assert!(ingest(&*db, "/tmp/sample/project", "m1", &good, None).is_err());
    assert_eq!(stored(&data), []);
}

pub fn ahub_executions_stay_unique_across_concurrent_writers(
    factory: Factory,
    stored: ExecutionsStored,
) {
    let data = TempDir::new().unwrap();
    let writers: Vec<_> = (0..4).map(|_| factory(&data)).collect();
    let ready = std::sync::Barrier::new(writers.len());
    // Four stores race: two send the same row, two claim its attempt at other offsets.
    let outcomes: Vec<_> = std::thread::scope(|threads| {
        let running: Vec<_> = writers
            .into_iter()
            .zip([1, 1, 2, 3])
            .map(|(db, offset)| {
                let ready = &ready;
                threads.spawn(move || {
                    let content = if offset == 1 { A } else { B };
                    ready.wait();
                    ingest(
                        &*db,
                        "demo",
                        "m1",
                        &[row(EPOCH, offset, A, content, "raced")],
                        None,
                    )
                    .map(|report| (report.uploaded, report.deduped))
                    .map_err(|error| {
                        matches!(
                            error.downcast_ref::<AhubConflict>(),
                            Some(AhubConflict::Row)
                        )
                    })
                })
            })
            .collect();
        running
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect()
    });
    let stored_once = outcomes.iter().filter(|o| **o == Ok((1, 0))).count();
    assert_eq!(stored_once, 1, "{outcomes:?}");
    assert!(
        outcomes
            .iter()
            .all(|o| matches!(o, Ok((1, 0) | (0, 1)) | Err(true))),
        "{outcomes:?}"
    );
    assert_eq!(stored(&data).len(), 1);
}

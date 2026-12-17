use asrv_storage::{
    AdecConflict, AdecCursorAdvance, AdecIngest, AdecOutcome, AdecProposal, StorageBackend,
};
use tempfile::TempDir;

use crate::Factory;

const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SOURCE: &str = "adec:example/demo";

fn route(id: &'static str, pii: Option<bool>, sha: &'static str) -> AdecProposal<'static> {
    AdecProposal {
        shadow_id: id,
        kind: "route",
        at: "2026-11-30T11:00:00.000Z",
        pii,
        subject_id: "coding",
        choice: Some("fast"),
        effort: Some("low"),
        margin: "0.2",
        abstain: None,
        fallback_applied: Some(false),
        legacy_sha256: &[],
        content_sha256: sha,
        row: "{}",
    }
}

fn outcome(
    id: &'static str,
    at: &'static str,
    label: &'static str,
    sha: &'static str,
) -> AdecOutcome<'static> {
    AdecOutcome {
        shadow_id: id,
        at,
        label,
        legacy_sha256: &[],
        content_sha256: sha,
    }
}

fn batch<'a>(
    proposals: &'a [AdecProposal<'a>],
    outcomes: &'a [AdecOutcome<'a>],
    cursor: Option<AdecCursorAdvance<'a>>,
) -> AdecIngest<'a> {
    AdecIngest {
        machine_id: "m1",
        project_id: "example/demo",
        source: SOURCE,
        proposals,
        outcomes,
        cursor,
    }
}

fn conflict(storage: &dyn StorageBackend, ingest: &AdecIngest<'_>) -> AdecConflict {
    let error = storage.ingest_adec(ingest, 1).err().expect("conflict");
    *error.downcast_ref::<AdecConflict>().expect("adec conflict")
}

pub fn adec_snapshot_reconstructs_proposals_and_batched_labels(factory: Factory) {
    let data = TempDir::new().unwrap();
    let db = factory(&data);
    let snapshot = || asrv_storage::DatasetSnapshot {
        project: "example/demo",
        revision: db.adec_dataset_revision("example/demo").unwrap(),
    };
    let read = |at| db.adec_shadow_at(at, "m1", "s1").unwrap();
    let push = |rows: &[AdecProposal<'_>], outcomes: &[AdecOutcome<'_>]| {
        db.ingest_adec(&batch(rows, outcomes, None), 1).unwrap();
    };
    push(&[], &[outcome("s1", "01", "failed", SHA_A)]);
    let before = snapshot();
    push(&[route("s1", Some(false), SHA_B)], &[]);
    let original = snapshot();
    push(
        &[],
        &[
            outcome("s1", "02", "completed", SHA_A),
            outcome("s1", "03", "retried", SHA_B),
        ],
    );
    let relabeled = snapshot();
    push(&[], &[outcome("s1", "04", "failed", SHA_A)]);
    assert!(read(before).is_none());
    assert_eq!(
        read(original).unwrap().outcome_label.as_deref(),
        Some("failed")
    );
    assert_eq!(
        read(relabeled).unwrap().outcome_label.as_deref(),
        Some("retried")
    );
    assert_eq!(
        read(snapshot()).unwrap().outcome_label.as_deref(),
        Some("failed")
    );
    assert!(
        read(asrv_storage::DatasetSnapshot {
            project: "other",
            ..original
        })
        .is_none()
    );

    // Two commits already replaced the label. The batch with two outcomes
    // used just one history slot. The 129th replacement drops the first one.
    for i in 0..127 {
        let at = format!("05-{i:03}");
        let label = if i % 2 == 0 { "retried" } else { "failed" };
        push(
            &[],
            &[AdecOutcome {
                at: &at,
                ..outcome("s1", "05", label, SHA_B)
            }],
        );
    }
    let (floor, latest) = db.adec_dataset_window(original.project).unwrap();
    assert_eq!(floor, relabeled.revision);
    assert_eq!(latest, relabeled.revision + 128);
    assert_eq!(
        read(relabeled).unwrap().outcome_label.as_deref(),
        Some("retried")
    );
    assert_eq!(db.adec_dataset_window("other").unwrap(), (0, 0));
}

pub fn adec_legacy_hash_replay_preserves_the_proposal_and_outcome(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage = storage.as_ref();
    let proposals = [AdecProposal {
        margin: "0.09090909090909093",
        ..route("s1", Some(false), SHA_A)
    }];
    let outcomes = [outcome("s1", "2026-12-01T00:00:00.000Z", "accepted", SHA_B)];
    let original = batch(&proposals, &outcomes, None);
    assert_eq!(storage.ingest_adec(&original, 1).unwrap().uploaded, 2);

    // The proposal and the same-time outcome have separate stored hashes.
    let mut replay_proposals = [AdecProposal {
        margin: "0.09090909090909091",
        content_sha256: &"c".repeat(64),
        legacy_sha256: &[SHA_A.to_owned()],
        ..proposals[0]
    }];
    let mut replay_outcomes = [AdecOutcome {
        content_sha256: &"d".repeat(64),
        legacy_sha256: &[SHA_B.to_owned()],
        ..outcomes[0]
    }];
    let replay = batch(&replay_proposals, &replay_outcomes, None);
    let report = storage.ingest_adec(&replay, 2).unwrap();
    assert_eq!((report.uploaded, report.deduped), (0, 2));
    let shadow = storage.adec_shadow("m1", "s1").unwrap().unwrap();
    assert_eq!(shadow.margin.as_deref(), Some(proposals[0].margin));
    assert_eq!(storage.ingest_adec(&original, 3).unwrap().deduped, 2);

    // A nonempty list alone must not bypass either conflict check.
    let unrelated = ["e".repeat(64)];
    replay_proposals[0].legacy_sha256 = &unrelated;
    replay_outcomes[0].legacy_sha256 = &unrelated;
    assert_eq!(
        conflict(storage, &batch(&replay_proposals, &[], None)),
        AdecConflict::Row
    );
    assert_eq!(
        conflict(storage, &batch(&[], &replay_outcomes, None)),
        AdecConflict::Row
    );
}

pub fn adec_shadows_keep_pii_and_outcomes_and_fence_the_cursor(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();

    // An outcome can arrive before its proposal; pii stays unknown, never public.
    let early = [outcome("s2", "2026-12-01T00:00:00.000Z", "accepted", SHA_A)];
    let report = storage
        .ingest_adec(
            &batch(
                &[],
                &early,
                Some(AdecCursorAdvance {
                    expected: None,
                    next: "c1",
                }),
            ),
            10,
        )
        .unwrap();
    assert_eq!(report.uploaded, 1);
    let proposals = [route("s1", Some(true), SHA_A), route("s2", None, SHA_B)];
    let report = storage
        .ingest_adec(
            &batch(
                &proposals,
                &[],
                Some(AdecCursorAdvance {
                    expected: Some("c1"),
                    next: "c2",
                }),
            ),
            11,
        )
        .unwrap();
    assert_eq!((report.uploaded, report.deduped), (2, 0));
    assert_eq!(
        storage.adec_cursor("m1", SOURCE).unwrap().as_deref(),
        Some("c2")
    );
    let s1 = storage.adec_shadow("m1", "s1").unwrap().unwrap();
    assert_eq!(s1.pii, Some(true));
    assert_eq!(s1.kind.as_deref(), Some("route"));
    assert_eq!(s1.margin.as_deref(), Some("0.2"));
    assert_eq!(s1.outcome_label, None);
    let s2 = storage.adec_shadow("m1", "s2").unwrap().unwrap();
    assert_eq!(s2.pii, None);
    assert_eq!(s2.outcome_label.as_deref(), Some("accepted"));
    assert_eq!(s2.project_id, "example/demo");

    // Replays dedupe; a later relabel wins and an older one is ignored.
    let relabel = [
        outcome("s2", "2026-12-02T00:00:00.000Z", "rejected", SHA_B),
        outcome("s2", "2026-12-01T00:00:00.000Z", "accepted", SHA_A),
    ];
    let report = storage
        .ingest_adec(&batch(&proposals, &relabel, None), 12)
        .unwrap();
    assert_eq!((report.uploaded, report.deduped), (1, 3));
    assert_eq!(
        storage
            .adec_shadow("m1", "s2")
            .unwrap()
            .unwrap()
            .outcome_label
            .as_deref(),
        Some("rejected")
    );

    // Changed content, a same-time relabel and a stale cursor are conflicts.
    assert_eq!(
        conflict(
            storage,
            &batch(&[route("s1", Some(false), SHA_B)], &[], None)
        ),
        AdecConflict::Row
    );
    assert_eq!(
        conflict(
            storage,
            &batch(
                &[],
                &[outcome("s2", "2026-12-02T00:00:00.000Z", "x", SHA_A)],
                None
            )
        ),
        AdecConflict::Row
    );
    assert_eq!(
        conflict(
            storage,
            &batch(
                &[],
                &[],
                Some(AdecCursorAdvance {
                    expected: Some("c1"),
                    next: "c3"
                })
            )
        ),
        AdecConflict::Cursor
    );
    assert_eq!(
        storage.adec_cursor("m1", SOURCE).unwrap().as_deref(),
        Some("c2")
    );
    assert_eq!(storage.adec_cursor("m2", SOURCE).unwrap(), None);

    // The same shadow ID under another project is refused, not merged.
    let other = AdecIngest {
        project_id: "example/other",
        source: "adec:example/other",
        ..batch(&proposals, &[], None)
    };
    assert_eq!(conflict(storage, &other), AdecConflict::Row);
}

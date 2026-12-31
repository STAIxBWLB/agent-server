use asrv_storage::{
    AhubConflict, AhubCursorAdvance, AhubEvent, AhubIngest, AhubLoss, IngestReport, Result,
    StorageBackend,
};
use tempfile::TempDir;

use crate::Factory;

const EPOCH: &str = "59e49638dfc77f63dfffdd05cbdd1119";
const SHA_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SHA_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SHA_C: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

fn event(offset: u64, sha: &'static str) -> AhubEvent<'static> {
    event_with_row(offset, sha, "{}")
}

fn event_with_row(offset: u64, sha: &'static str, row: &'static str) -> AhubEvent<'static> {
    AhubEvent {
        epoch: EPOCH,
        offset,
        at: "2026-12-11T04:37:56.446Z",
        kind: "task",
        task_id: Some(7),
        turn_id: None,
        pii: offset == 0,
        private: false,
        legacy_sha256: &[],
        content_sha256: sha,
        row,
    }
}

fn usage_event(offset: u64, sha: &'static str, row: &'static str) -> AhubEvent<'static> {
    AhubEvent {
        kind: "usage",
        task_id: None,
        ..event_with_row(offset, sha, row)
    }
}

fn route_event(offset: u64, sha: &'static str, row: &'static str) -> AhubEvent<'static> {
    AhubEvent {
        kind: "route",
        task_id: None,
        turn_id: Some("turn-1"),
        ..event_with_row(offset, sha, row)
    }
}

fn ingest_one(
    storage: &dyn StorageBackend,
    event: &AhubEvent<'_>,
    now: i64,
) -> Result<IngestReport> {
    storage.ingest_ahub(
        &AhubIngest {
            losses: &[],
            machine_id: "m1",
            project_id: "local:demo",
            source: "ahub:local:demo",
            events: std::slice::from_ref(event),
            cursor: None,
        },
        now,
    )
}

fn conflict(error: Box<dyn std::error::Error + Send + Sync>) -> AhubConflict {
    *error.downcast_ref::<AhubConflict>().expect("ahub conflict")
}

pub fn adec_dataset_seeks_routes_tasks_and_loss_ends(factory: Factory) {
    let data = TempDir::new().unwrap();
    let db = factory(&data);
    let events = [
        event(0, SHA_A),
        route_event(1, SHA_A, ADEC_CHANGED_ID_ROW),
        route_event(2, SHA_A, BASE_ROUTE_ROW),
        route_event(3, SHA_A, ADEC_FULL_ROUTE_ROW),
        route_event(4, SHA_B, ADEC_ID_ROUTE_ROW),
        event(5, SHA_C),
    ];
    let loss = AhubLoss {
        epoch: EPOCH.into(),
        from: 2,
        to: 10,
    };
    let losses = [
        loss.clone(),
        AhubLoss {
            from: 3,
            to: 5,
            ..loss
        },
    ];
    let batch = AhubIngest {
        machine_id: "fixture",
        project_id: "one",
        source: "ahub:one",
        events: &events,
        losses: &losses,
        cursor: None,
    };
    assert_eq!(db.adec_dataset_revision("one").unwrap(), 0);
    db.ingest_ahub(&batch, 1).unwrap();
    let revision = db.adec_dataset_revision("one").unwrap();
    assert!(revision > 0);
    db.ingest_ahub(&batch, 2).unwrap();
    assert_eq!(db.adec_dataset_revision("one").unwrap(), revision);
    assert_eq!(db.adec_dataset_revision("two").unwrap(), 0);
    let snapshot = asrv_storage::DatasetSnapshot {
        project: "one",
        revision,
    };
    let mut after = None;
    for offset in [3, 4, 1] {
        let page = db.ahub_route_page(snapshot, after.as_ref(), 1).unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!(page[0].offset, offset);
        let row: serde_json::Value = serde_json::from_str(&page[0].row).unwrap();
        after = Some(asrv_storage::AhubRouteKey {
            id: row["adecId"].as_str().unwrap().into(),
            epoch: EPOCH.into(),
            offset,
        });
    }
    assert!(
        db.ahub_route_page(snapshot, after.as_ref(), 1)
            .unwrap()
            .is_empty()
    );
    assert!(
        db.ahub_route_page(
            asrv_storage::DatasetSnapshot {
                project: "two",
                revision: 0
            },
            None,
            1
        )
        .unwrap()
        .is_empty()
    );
    let key = asrv_storage::AhubTaskKey {
        machine: "fixture".into(),
        epoch: EPOCH.into(),
        task_id: 7,
    };
    assert_eq!(
        db.ahub_task_page(snapshot, &key, -1, 1).unwrap()[0].offset,
        0
    );
    assert_eq!(
        db.ahub_task_page(snapshot, &key, 0, 1).unwrap()[0].offset,
        5
    );
    assert!(db.ahub_task_page(snapshot, &key, 5, 1).unwrap().is_empty());
    assert_eq!(db.ahub_loss_end(snapshot, "fixture", EPOCH).unwrap(), 10);
    assert_eq!(db.ahub_loss_end(snapshot, "other", EPOCH).unwrap(), 0);
}

pub fn ahub_losses_are_scoped_idempotent_and_atomic(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let loss = AhubLoss {
        epoch: EPOCH.into(),
        from: 10,
        to: 70,
    };
    let batch = AhubIngest {
        machine_id: "fixture",
        project_id: "one",
        source: "ahub:one",
        events: &[event(70, SHA_A)],
        losses: std::slice::from_ref(&loss),
        cursor: Some(AhubCursorAdvance {
            expected: None,
            next: "after",
        }),
    };
    storage.ingest_ahub(&batch, 1).unwrap();
    storage
        .ingest_ahub(
            &AhubIngest {
                cursor: None,
                ..batch
            },
            2,
        )
        .unwrap();
    assert!(storage.ahub_losses("two").unwrap().is_empty());
    let other = AhubLoss {
        from: 100,
        to: 200,
        ..loss.clone()
    };
    let stale = AhubIngest {
        losses: std::slice::from_ref(&other),
        ..batch
    };
    assert_eq!(
        conflict(storage.ingest_ahub(&stale, 3).err().unwrap()),
        AhubConflict::Cursor
    );
    let changed = AhubIngest {
        events: &[event_with_row(70, SHA_B, r#"{"changed":true}"#)],
        cursor: Some(AhubCursorAdvance {
            expected: Some("after"),
            next: "end",
        }),
        ..stale
    };
    assert_eq!(
        conflict(storage.ingest_ahub(&changed, 4).err().unwrap()),
        AhubConflict::Row
    );
    assert_eq!(
        storage
            .ahub_cursor("fixture", "ahub:one")
            .unwrap()
            .as_deref(),
        Some("after")
    );
    assert_eq!(
        storage.ahub_losses("one").unwrap(),
        vec![("fixture".into(), loss)]
    );
}

pub fn ahub_events_dedupe_and_cursor_advances_only_from_its_expected_value(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let source = "ahub:local:demo";
    assert_eq!(storage.ahub_cursor("m1", source).unwrap(), None);
    let events = [event(0, SHA_A), event(176, SHA_B)];
    let batch = |events, cursor| AhubIngest {
        losses: &[],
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
    let changed = [event_with_row(0, SHA_B, r#"{"changed":true}"#)];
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

const BASE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":200,"at":"2026-12-11T04:37:56.446Z","kind":"task","taskId":7,"pii":false,"private":false}"#;
const ENRICHED_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":200,"at":"2026-12-11T04:37:56.446Z","kind":"task","taskId":7,"event":"done","state":"approved","class":"implement","pii":false,"private":false}"#;
const CHANGED_EVENT_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":200,"at":"2026-12-11T04:37:56.446Z","kind":"task","taskId":7,"event":"planned","state":"approved","class":"implement","pii":false,"private":false}"#;
const CHANGED_BASE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":200,"at":"2026-12-11T04:37:56.446Z","kind":"task","taskId":8,"event":"done","state":"approved","class":"implement","pii":false,"private":false}"#;
const INCOMPARABLE_STORED_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":201,"at":"2026-12-11T04:37:56.446Z","kind":"task","taskId":7,"event":"done","pii":false,"private":false}"#;
const INCOMPARABLE_INCOMING_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":201,"at":"2026-12-11T04:37:56.446Z","kind":"task","taskId":7,"state":"approved","pii":false,"private":false}"#;
const BASE_USAGE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":202,"at":"2026-12-11T04:37:56.446Z","kind":"usage","usage":{"inputTokens":12},"pii":false,"private":false}"#;
const ENRICHED_USAGE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":202,"at":"2026-12-11T04:37:56.446Z","kind":"usage","usage":{"inputTokens":12},"provider":"synthetic-provider","servedModel":"synthetic-model-1","pii":false,"private":false}"#;
const CHANGED_USAGE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":202,"at":"2026-12-11T04:37:56.446Z","kind":"usage","usage":{"inputTokens":12},"provider":"synthetic-provider","servedModel":"synthetic-model-2","pii":false,"private":false}"#;

pub fn ahub_replay_promotes_new_fields_and_dedupes_older_rows(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let old = event_with_row(200, SHA_A, BASE_ROW);
    assert_eq!(ingest_one(storage, &old, 1).unwrap().uploaded, 1);

    let enriched = event_with_row(200, SHA_B, ENRICHED_ROW);
    let report = ingest_one(storage, &enriched, 2).unwrap();
    assert_eq!((report.uploaded, report.deduped), (0, 1));

    // A replay from an older hub keeps the richer stored row and counts as deduped.
    assert_eq!(ingest_one(storage, &old, 3).unwrap().deduped, 1);

    // The enriched row and its hash replaced the prior row: changing an overlapping
    // event field now conflicts instead of being treated as another enrichment.
    let changed = event_with_row(200, SHA_C, CHANGED_EVENT_ROW);
    let failure = ingest_one(storage, &changed, 4).err().unwrap();
    assert_eq!(conflict(failure), AhubConflict::Row);

    let old_usage = usage_event(202, SHA_A, BASE_USAGE_ROW);
    assert_eq!(ingest_one(storage, &old_usage, 5).unwrap().uploaded, 1);
    let enriched_usage = usage_event(202, SHA_B, ENRICHED_USAGE_ROW);
    assert_eq!(ingest_one(storage, &enriched_usage, 6).unwrap().deduped, 1);
    assert_eq!(ingest_one(storage, &old_usage, 7).unwrap().deduped, 1);
    let changed_model = usage_event(202, SHA_C, CHANGED_USAGE_ROW);
    let failure = ingest_one(storage, &changed_model, 8).err().unwrap();
    assert_eq!(conflict(failure), AhubConflict::Row);
}

pub fn ahub_replay_conflicts_on_remaining_row_and_shared_field_differences(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let old = event_with_row(200, SHA_A, BASE_ROW);
    ingest_one(storage, &old, 1).unwrap();

    let changed_base = event_with_row(200, SHA_B, CHANGED_BASE_ROW);
    let failure = ingest_one(storage, &changed_base, 2).err().unwrap();
    assert_eq!(conflict(failure), AhubConflict::Row);

    let richer = event_with_row(200, SHA_B, ENRICHED_ROW);
    ingest_one(storage, &richer, 3).unwrap();
    let changed_value = event_with_row(200, SHA_C, CHANGED_EVENT_ROW);
    let failure = ingest_one(storage, &changed_value, 4).err().unwrap();
    assert_eq!(conflict(failure), AhubConflict::Row);
}

pub fn ahub_replay_conflicts_on_incomparable_new_field_sets(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let stored = event_with_row(201, SHA_A, INCOMPARABLE_STORED_ROW);
    ingest_one(storage, &stored, 1).unwrap();
    let incoming = event_with_row(201, SHA_B, INCOMPARABLE_INCOMING_ROW);
    let failure = ingest_one(storage, &incoming, 2).err().unwrap();
    assert_eq!(conflict(failure), AhubConflict::Row);
}

pub fn ahub_kind_pages_read_only_one_project_and_its_kinds(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let events = [
        event(30, SHA_A),
        usage_event(20, SHA_B, "{}"),
        route_event(10, SHA_C, "{}"),
    ];
    for project in ["one", "two"] {
        storage
            .ingest_ahub(
                &AhubIngest {
                    losses: &[],
                    machine_id: "fixture",
                    project_id: project,
                    source: &format!("ahub:{project}"),
                    events: &events,
                    cursor: None,
                },
                1,
            )
            .unwrap();
    }
    let page = |project, kinds: &[&str], after, limit| {
        storage
            .ahub_kind_page(project, kinds, after, limit)
            .unwrap()
    };
    let rows = page("one", &["task", "route"], None, 9);
    assert_eq!(rows.len(), 2);
    assert!(
        rows.iter()
            .all(|r| r.project_id == "one" && r.machine_id == "fixture" && r.epoch == EPOCH)
    );
    assert_eq!((rows[0].kind.as_str(), rows[0].offset), ("route", 10));
    assert_eq!((rows[1].kind.as_str(), rows[1].offset), ("task", 30));
    let routes = page("one", &["route"], None, 9);
    assert_eq!(routes.iter().map(|r| r.offset).collect::<Vec<_>>(), [10]);
    assert!(page("one", &[], None, 9).is_empty());
    assert!(page("others", &["task", "route"], None, 9).is_empty());
}

pub fn ahub_kind_pages_cross_epochs_without_gaps(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    // A later epoch starts again at a lower offset.
    let next = "f".repeat(32);
    let mut events = vec![
        event(10, SHA_A),
        usage_event(20, SHA_B, "{}"),
        event(30, SHA_C),
        event(40, SHA_A),
    ];
    for (offset, sha256) in [(5, SHA_B), (30, SHA_C)] {
        events.push(AhubEvent {
            epoch: &next,
            ..event(offset, sha256)
        });
    }
    storage
        .ingest_ahub(
            &AhubIngest {
                losses: &[],
                machine_id: "fixture",
                project_id: "one",
                source: "ahub:one",
                events: &events,
                cursor: None,
            },
            1,
        )
        .unwrap();
    for limit in 1..=6 {
        let mut seen = Vec::<(String, i64)>::new();
        loop {
            let after = seen.last().map(|(epoch, offset)| (epoch.as_str(), *offset));
            let rows = storage
                .ahub_kind_page("one", &["task"], after, limit)
                .unwrap();
            assert!(rows.len() <= limit);
            if rows.is_empty() {
                break;
            }
            seen.extend(rows.into_iter().map(|row| (row.epoch, row.offset)));
        }
        let seen: Vec<_> = seen.iter().map(|(e, o)| (e.as_str(), *o)).collect();
        assert_eq!(
            seen,
            [
                (EPOCH, 10),
                (EPOCH, 30),
                (EPOCH, 40),
                (&next, 5),
                (&next, 30)
            ]
        );
    }
}

pub fn ahub_kind_pages_keep_task_history_and_usage_rows(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    const TASK_ROW: &str = r#"{"kind":"task","at":"2025-01-01T00:00:00Z"}"#;
    const OLD_USAGE_ROW: &str = r#"{"kind":"usage","at":"2025-01-01T00:00:00Z"}"#;
    const NEW_USAGE_ROW: &str = r#"{"kind":"usage","at":"2026-12-11T00:00:00Z"}"#;
    const OFFSET_USAGE_ROW: &str = r#"{"kind":"usage","at":"2026-12-10T23:30:00-01:00"}"#;
    const BAD_USAGE_ROW: &str = r#"{"kind":"usage","at":"not-a-time"}"#;
    let task = AhubEvent {
        at: "2025-01-01T00:00:00Z",
        ..event_with_row(300, SHA_A, TASK_ROW)
    };
    let older_usage = AhubEvent {
        at: "2025-01-01T00:00:00Z",
        kind: "usage",
        task_id: None,
        ..event_with_row(301, SHA_B, OLD_USAGE_ROW)
    };
    let recent_usage = AhubEvent {
        at: "2026-12-11T00:00:00Z",
        kind: "usage",
        task_id: None,
        ..event_with_row(302, SHA_C, NEW_USAGE_ROW)
    };
    let offset_usage = AhubEvent {
        at: "2026-12-10T23:30:00-01:00",
        kind: "usage",
        task_id: None,
        ..event_with_row(303, SHA_A, OFFSET_USAGE_ROW)
    };
    let bad_usage = AhubEvent {
        at: "not-a-time",
        kind: "usage",
        task_id: None,
        ..event_with_row(304, SHA_B, BAD_USAGE_ROW)
    };
    let events = [task, older_usage, recent_usage, offset_usage, bad_usage];
    storage
        .ingest_ahub(
            &AhubIngest {
                losses: &[],
                machine_id: "m1",
                project_id: "local:demo",
                source: "ahub:local:demo",
                events: &events,
                cursor: None,
            },
            9,
        )
        .unwrap();

    let rows = storage
        .ahub_kind_page("local:demo", &["task", "usage"], None, 9)
        .unwrap();
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0].kind, "task");
    assert_eq!(rows[0].row, TASK_ROW);
    assert_eq!(rows[1].kind, "usage");
    assert_eq!(rows[1].row, OLD_USAGE_ROW);
    assert_eq!(rows[2].row, NEW_USAGE_ROW);
    assert_eq!(rows[3].row, OFFSET_USAGE_ROW);
    assert_eq!(rows[4].row, BAD_USAGE_ROW);
}

const BASE_ROUTE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":203,"at":"2026-12-11T04:37:56.446Z","kind":"route","turnId":"turn-1","pii":false,"private":false}"#;
const ADEC_ID_ROUTE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":203,"at":"2026-12-11T04:37:56.446Z","kind":"route","turnId":"turn-1","adecId":"0123456789abcdef0123456789abcdef","pii":false,"private":false}"#;
const ADEC_FULL_ROUTE_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":203,"at":"2026-12-11T04:37:56.446Z","kind":"route","turnId":"turn-1","adecId":"0123456789abcdef0123456789abcdef","adecApplied":true,"pii":false,"private":false}"#;
const ADEC_CHANGED_APPLIED_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":203,"at":"2026-12-11T04:37:56.446Z","kind":"route","turnId":"turn-1","adecId":"0123456789abcdef0123456789abcdef","adecApplied":false,"pii":false,"private":false}"#;
const ADEC_CHANGED_ID_ROW: &str = r#"{"schema":"agent-hub.events-export/v1","projectId":"local:demo","epoch":"59e49638dfc77f63dfffdd05cbdd1119","offset":203,"at":"2026-12-11T04:37:56.446Z","kind":"route","turnId":"turn-1","adecId":"fedcba9876543210fedcba9876543210","pii":false,"private":false}"#;
const SHA_D: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

pub fn ahub_replay_covers_adec_route_fields(factory: Factory) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let base = route_event(203, SHA_A, BASE_ROUTE_ROW);
    assert_eq!(ingest_one(storage, &base, 1).unwrap().uploaded, 1);

    // A richer replay adds adecId, then adecApplied, to the stored row.
    let with_id = route_event(203, SHA_B, ADEC_ID_ROUTE_ROW);
    assert_eq!(ingest_one(storage, &with_id, 2).unwrap().deduped, 1);
    let full = route_event(203, SHA_C, ADEC_FULL_ROUTE_ROW);
    assert_eq!(ingest_one(storage, &full, 3).unwrap().deduped, 1);

    // Older replays keep the fuller stored row.
    assert_eq!(ingest_one(storage, &with_id, 4).unwrap().deduped, 1);
    assert_eq!(ingest_one(storage, &base, 5).unwrap().deduped, 1);
    assert_eq!(ingest_one(storage, &full, 6).unwrap().deduped, 1);

    // A changed value conflicts.
    for row in [ADEC_CHANGED_APPLIED_ROW, ADEC_CHANGED_ID_ROW] {
        let changed = route_event(203, SHA_D, row);
        let failure = ingest_one(storage, &changed, 7).err().unwrap();
        assert_eq!(conflict(failure), AhubConflict::Row);
    }
}

/// Reads the persisted `(content_sha256, row)` at a stream position straight from the
/// backend's table, so tests observe storage rather than ingest counters.
pub type AhubStored = fn(&TempDir, &str, u64) -> Option<(String, String)>;

const LEGACY_PAGES: [&str; 3] = [
    include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-page.jsonl"),
    include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-rotated.jsonl"),
    include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl"),
];
const ADEC_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-adec-route-page.jsonl");
const SPEC_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.65.0-spec.jsonl");
// Synthetic: no agent-hub release writes `specsFreshness` yet.
const FRESHNESS_PAGE: &str =
    include_str!("../../../asrv-cli/tests/fixtures/ahub-specs-freshness-page.jsonl");
const COVERING_PAGE: &str =
    include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.66.0-spec.jsonl");
const ONE_OF_ELEVEN: &str =
    include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.65.0-one-of-eleven.jsonl");

fn sha(row: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(row.as_bytes()))
}

/// Ingest one fixture line verbatim, attributed like the server does.
fn ingest_line(storage: &dyn StorageBackend, line: &str, now: i64) -> Result<IngestReport> {
    ingest_line_with_legacy(storage, line, &[], now)
}

fn ingest_line_with_legacy(
    storage: &dyn StorageBackend,
    line: &str,
    legacy_sha256: &[String],
    now: i64,
) -> Result<IngestReport> {
    let value: serde_json::Value = serde_json::from_str(line).unwrap();
    let project = value["projectId"].as_str().unwrap();
    let hash = sha(line);
    let event = AhubEvent {
        epoch: value["epoch"].as_str().unwrap(),
        offset: value["offset"].as_u64().unwrap(),
        at: value["at"].as_str().unwrap(),
        kind: value["kind"].as_str().unwrap(),
        task_id: value["taskId"].as_u64(),
        turn_id: value["turnId"].as_str(),
        pii: value["pii"].as_bool().unwrap(),
        private: value["private"].as_bool().unwrap(),
        legacy_sha256,
        content_sha256: &hash,
        row: line,
    };
    let source = format!("ahub:{project}");
    storage.ingest_ahub(
        &AhubIngest {
            losses: &[],
            machine_id: "m1",
            project_id: project,
            source: &source,
            events: std::slice::from_ref(&event),
            cursor: None,
        },
        now,
    )
}

fn rows_of(page: &str) -> Vec<&str> {
    page.lines()
        .filter(|line| !line.contains(r#""type":"trailer""#))
        .collect()
}

fn offset_of(line: &str) -> u64 {
    serde_json::from_str::<serde_json::Value>(line).unwrap()["offset"]
        .as_u64()
        .unwrap()
}

/// Every legacy fixture row, the rotated page's token rows included, is persisted
/// byte-for-byte under its own content hash and dedupes on replay.
pub fn ahub_legacy_fixture_rows_persist_verbatim(factory: Factory, stored: AhubStored) {
    let lines: Vec<&str> = LEGACY_PAGES.iter().flat_map(|page| rows_of(page)).collect();
    assert_eq!(lines.len(), 8);
    check_pages(factory, stored, &LEGACY_PAGES);
}

pub fn ahub_receipt_rows_persist_verbatim(factory: Factory, stored: AhubStored) {
    check_pages(
        factory,
        stored,
        &[
            SPEC_PAGE,
            COVERING_PAGE,
            FRESHNESS_PAGE,
            include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.65.0-skill.jsonl"),
            ONE_OF_ELEVEN,
        ],
    );
}

pub fn ahub_legacy_hash_replay_preserves_the_receipt(factory: Factory, stored: AhubStored) {
    let skill = rows_of(ONE_OF_ELEVEN)[0];
    let spec = rows_of(COVERING_PAGE)[3];
    for (current, old) in [
        (
            skill,
            skill.replace("0.09090909090909091", "0.09090909090909093"),
        ),
        // The old row also predates `specsCovering`. The replay must not attach it.
        (
            spec,
            rows_of(SPEC_PAGE)[3].replace("0.3333333333333333", "0.33333333333333337"),
        ),
    ] {
        let data = TempDir::new().unwrap();
        let storage = factory(&data);
        let storage = storage.as_ref();
        let number = |line: &str| {
            let row: serde_json::Value = serde_json::from_str(line).unwrap();
            let ratio = row.get("skillsReadRatio").or(row.get("specsReadRatio"));
            ratio.unwrap().as_f64().unwrap()
        };
        assert_ne!(number(&old), number(current));
        assert_eq!(ingest_line(storage, &old, 1).unwrap().uploaded, 1);

        // The ratio differs, so enrichment alone cannot deduplicate this replay.
        let candidates = [SHA_C.to_owned(), sha(&old)];
        let error = ingest_line_with_legacy(storage, current, &candidates[..1], 2)
            .err()
            .unwrap();
        assert_eq!(conflict(error), AhubConflict::Row);
        let report = ingest_line_with_legacy(storage, current, &candidates, 3).unwrap();
        assert_eq!((report.uploaded, report.deduped), (0, 1));
        assert_eq!(
            stored(&data, "local:0123456789abcdef", offset_of(current)),
            Some((sha(&old), old))
        );
    }
}

/// The v0.66.0 page repeats the v0.65.0 stream positions with `specsCovering` added.
pub fn ahub_specs_covering_replays_persist_the_fuller_row(factory: Factory, stored: AhubStored) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let row = |line: &str| Some((sha(line), line.to_owned()));
    for (old, new) in rows_of(SPEC_PAGE).into_iter().zip(rows_of(COVERING_PAGE)) {
        let at = || stored(&data, "local:0123456789abcdef", offset_of(new));
        assert_eq!(ingest_line(storage, old, 1).unwrap().uploaded, 1);
        assert_eq!(at(), row(old));
        for line in [new, old, new] {
            assert_eq!(ingest_line(storage, line, 2).unwrap().deduped, 1);
            assert_eq!(at(), row(new));
        }
        let mut changed: serde_json::Value = serde_json::from_str(new).unwrap();
        if let Some(id) = changed.pointer_mut("/specsCovering/0") {
            *id = "a".repeat(64).into();
            let error = ingest_line(storage, &changed.to_string(), 3).err().unwrap();
            assert_eq!(conflict(error), AhubConflict::Row);
            assert_eq!(at(), row(new));
        }
    }
}

/// Bare, then with `specsCovering`, then with `specsFreshness`: each older row is
/// replayed after each step, and a changed state conflicts.
pub fn ahub_specs_freshness_replays_persist_the_fuller_row(factory: Factory, stored: AhubStored) {
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    let row = |line: &str| Some((sha(line), line.to_owned()));
    let without = |line: &str, field: &str| {
        let start = line.find(&format!(r#","{field}":["#)).unwrap();
        let end = start + line[start..].find(']').unwrap() + 1;
        format!("{}{}", &line[..start], &line[end..])
    };
    let rows: Vec<_> = rows_of(FRESHNESS_PAGE)
        .into_iter()
        .filter(|line| line.contains("specsFreshness"))
        .collect();
    assert_eq!(rows.len(), 3);
    for full in rows {
        let at = || stored(&data, "local:0123456789abcdef", offset_of(full));
        let covering = without(full, "specsFreshness");
        let bare = without(&covering, "specsCovering");
        assert_eq!(ingest_line(storage, &bare, 1).unwrap().uploaded, 1);
        for (line, kept) in [
            (covering.as_str(), covering.as_str()),
            (&bare, &covering),
            (full, full),
            (&covering, full),
            (&bare, full),
            (full, full),
        ] {
            assert_eq!(ingest_line(storage, line, 2).unwrap().deduped, 1);
            assert_eq!(at(), row(kept));
        }
        // Only the first state differs; key order and every other byte stay.
        let start = full.find(r#","specsFreshness":["#).unwrap();
        let state = start + full[start..].find(r#""state":""#).unwrap() + r#""state":""#.len();
        let end = state + full[state..].find('"').unwrap();
        assert_ne!(&full[state..end], "stale");
        let changed = format!("{}stale{}", &full[..state], &full[end..]);
        let error = ingest_line(storage, &changed, 3).err().unwrap();
        assert_eq!(conflict(error), AhubConflict::Row);
        assert_eq!(at(), row(full));
    }
}

fn check_pages(factory: Factory, stored: AhubStored, pages: &[&str]) {
    let project = "local:0123456789abcdef";
    // Some pages share stream positions. Use a new store per fixture.
    for page in pages {
        let data = TempDir::new().unwrap();
        let storage = factory(&data);
        let storage: &dyn StorageBackend = storage.as_ref();
        for line in rows_of(page) {
            assert_eq!(ingest_line(storage, line, 1).unwrap().uploaded, 1, "{line}");
            let expected = Some((sha(line), line.to_owned()));
            assert_eq!(stored(&data, project, offset_of(line)), expected);
            assert_eq!(ingest_line(storage, line, 2).unwrap().deduped, 1);
            assert_eq!(stored(&data, project, offset_of(line)), expected);
        }
    }
}

/// Persisted route rows across richer and reverse replays: the stored row is read after
/// the first ingest and after every older replay, before any richer row is sent again.
pub fn ahub_adec_route_replays_persist_the_fuller_row(factory: Factory, stored: AhubStored) {
    let project = "local:0123456789abcdef";
    let rows = rows_of(ADEC_PAGE);
    let full = rows[0];
    let offset = offset_of(full);
    // Older exports in the exporter's canonical field order.
    let id_only = full.replace(r#","adecApplied":true"#, "");
    let bare = id_only.replace(r#","adecId":"0123456789abcdef0123456789abcdef""#, "");
    assert!(id_only != full && bare != id_only && !bare.contains("adec"));
    let changed_applied = full.replace(r#""adecApplied":true"#, r#""adecApplied":false"#);
    let changed_id = full.replace(
        "0123456789abcdef0123456789abcdef",
        "fedcba9876543210fedcba9876543210",
    );
    assert!(changed_applied != full && changed_id != full);
    let at = |data: &TempDir| stored(data, project, offset);
    let row = |line: &str| Some((sha(line), line.to_owned()));

    // Every fixture row persists verbatim, including the one without ADEc fields.
    {
        let data = TempDir::new().unwrap();
        let storage = factory(&data);
        for line in &rows {
            assert_eq!(ingest_line(storage.as_ref(), line, 1).unwrap().uploaded, 1);
            assert_eq!(stored(&data, project, offset_of(line)), row(line));
        }
    }

    // Stepwise enrichment, bare -> id only -> full, with reverse replays inspected
    // before the next richer row.
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    assert_eq!(ingest_line(storage, &bare, 1).unwrap().uploaded, 1);
    assert_eq!(at(&data), row(&bare));
    let revision = storage.adec_dataset_revision(project).unwrap();
    assert_eq!(ingest_line(storage, &id_only, 2).unwrap().deduped, 1);
    let with_id = storage.adec_dataset_revision(project).unwrap();
    assert!(with_id > revision);
    assert_eq!(at(&data), row(&id_only));
    assert_eq!(ingest_line(storage, &bare, 3).unwrap().deduped, 1);
    assert_eq!(at(&data), row(&id_only));
    assert_eq!(ingest_line(storage, full, 4).unwrap().deduped, 1);
    assert_eq!(at(&data), row(full));
    assert_eq!(ingest_line(storage, &id_only, 5).unwrap().deduped, 1);
    assert_eq!(at(&data), row(full));
    assert_eq!(ingest_line(storage, &bare, 6).unwrap().deduped, 1);
    assert_eq!(at(&data), row(full));
    assert_eq!(ingest_line(storage, full, 7).unwrap().deduped, 1);
    assert_eq!(at(&data), row(full));

    let claims = |revision| {
        storage
            .ahub_route_page(asrv_storage::DatasetSnapshot { project, revision }, None, 1)
            .unwrap()
    };
    assert!(claims(revision).is_empty());
    let parsed = |line: &str| serde_json::from_str::<serde_json::Value>(line).unwrap();
    assert_eq!(parsed(&claims(with_id)[0].row), parsed(&id_only));
    assert_eq!(
        parsed(&claims(storage.adec_dataset_revision(project).unwrap())[0].row),
        parsed(full)
    );

    // Changed values conflict and leave the stored row untouched.
    for line in [&changed_applied, &changed_id] {
        let failure = ingest_line(storage, line, 8).err().unwrap();
        assert_eq!(conflict(failure), AhubConflict::Row);
        assert_eq!(at(&data), row(full));
    }

    // Direct jump bare -> full, then reverse replays.
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    ingest_line(storage, &bare, 1).unwrap();
    assert_eq!(ingest_line(storage, full, 2).unwrap().deduped, 1);
    assert_eq!(at(&data), row(full));
    assert_eq!(ingest_line(storage, &bare, 3).unwrap().deduped, 1);
    assert_eq!(at(&data), row(full));

    // A stored id-only row refuses a changed id even when the incoming row is richer.
    let data = TempDir::new().unwrap();
    let storage = factory(&data);
    let storage: &dyn StorageBackend = storage.as_ref();
    ingest_line(storage, &id_only, 1).unwrap();
    let failure = ingest_line(storage, &changed_id, 2).err().unwrap();
    assert_eq!(conflict(failure), AhubConflict::Row);
    assert_eq!(at(&data), row(&id_only));
}

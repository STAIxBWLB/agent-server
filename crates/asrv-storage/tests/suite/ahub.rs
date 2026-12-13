use asrv_storage::{
    AhubConflict, AhubCursorAdvance, AhubEvent, AhubIngest, IngestReport, Result, StorageBackend,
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

pub fn ahub_digest_rows_keep_task_history_and_usage_rows(factory: Factory) {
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
                machine_id: "m1",
                project_id: "local:demo",
                source: "ahub:local:demo",
                events: &events,
                cursor: None,
            },
            9,
        )
        .unwrap();

    let rows = storage.ahub_digest_rows().unwrap();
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

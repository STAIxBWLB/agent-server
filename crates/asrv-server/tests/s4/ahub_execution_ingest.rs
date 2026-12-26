//! `POST /v1/ingest/ahub/execution`: the opt-in execution evidence contract (#144).

use super::ahub_ingest_tests::{app, app_with_policy, call};
use super::*;

const PATH: &str = "/v1/ingest/ahub/execution";
const CURSOR: &str = "/v1/ingest/ahub/execution/cursor?machineId=fixture&projectId=demo";
const SCHEMA: &str = "asrv.ahub-execution/v1";
const EPOCH: &str = "59e49638dfc77f63dfffdd05cbdd1119";

fn opt_in(dir: &std::path::Path) {
    let config = json!({"ahubExecution": SCHEMA}).to_string();
    std::fs::write(dir.join("config.json"), config).unwrap();
}

/// One synthetic row; `changes` replaces or adds keys.
fn row(attempt: u32, changes: serde_json::Value) -> serde_json::Value {
    let mut row = json!({
        "epoch": EPOCH, "offset": attempt, "task": 1, "goal": 1, "owner": 1,
        "attempt": attempt, "head": 1, "verifier": 1, "environment": 1,
        "mode": "single", "state": "pass", "ms": 100, "tokens": 10, "privacy": "public",
    });
    for (key, value) in changes.as_object().unwrap() {
        row[key] = value.clone();
    }
    row
}

fn bundle(rows: serde_json::Value) -> serde_json::Value {
    json!({"schema": SCHEMA, "machineId": "fixture", "projectId": "demo", "rows": rows})
}

/// A 400 with guidance that does not repeat the refused value.
fn assert_refused(status: StatusCode, answer: &serde_json::Value, code: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{answer}");
    assert_eq!(answer["error"], code);
    assert!(answer["cause"].is_string() && answer["next"].is_string());
    assert!(!answer.to_string().contains("canary"));
}

/// Whether the database files hold `text` anywhere.
fn on_disk(dir: &std::path::Path, text: &str) -> bool {
    ["server.db", "server.db-wal"].iter().any(|name| {
        std::fs::read(dir.join(name)).is_ok_and(|bytes| {
            bytes
                .windows(text.len())
                .any(|window| window == text.as_bytes())
        })
    })
}

#[tokio::test]
async fn execution_evidence_is_off_until_the_operator_names_the_contract() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let config = dir.path().join("config.json");
    let off = (StatusCode::FORBIDDEN, "execution_evidence_disabled");
    let invalid = (StatusCode::SERVICE_UNAVAILABLE, "invalid_execution_config");
    for (text, (status, code)) in [
        (None, off),
        (Some("{}"), off),
        (Some(r#"{"ahubExecution":null}"#), off),
        (
            Some(r#"{"ahubExecution":"asrv.ahub-execution/v2"}"#),
            invalid,
        ),
        (Some(r#"{"ahubExecution":true}"#), invalid),
        (Some(r#"["asrv.ahub-execution/v1"]"#), invalid),
        (Some("not json"), invalid),
    ] {
        if let Some(text) = text {
            std::fs::write(&config, text).unwrap();
        }
        let body = bundle(json!([row(1, json!({}))]));
        // The opt-in answer comes first, whatever the rest of the request looks like.
        for (method, path, body) in [
            ("POST", PATH, Some(body)),
            ("POST", PATH, Some(json!([]))),
            ("GET", CURSOR, None),
            ("GET", "/v1/ingest/ahub/execution/cursor?canary=1", None),
        ] {
            let (got, answer) = call(&app, &token, method, path, body).await;
            assert_eq!((got, &answer["error"]), (status, &json!(code)), "{text:?}");
            assert!(answer["cause"].is_string() && answer["next"].is_string());
        }
    }
    assert!(!on_disk(dir.path(), EPOCH));

    // The setting is read per request, so turning it on needs no restart.
    opt_in(dir.path());
    let (status, state) = call(&app, &token, "GET", CURSOR, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state, json!({"schema": SCHEMA, "cursor": null}));
    for query in [
        "machineId=fixture",
        "machineId=fixture&machineId=fixture&projectId=demo",
        "machineId=fixture&projectId=demo&canary=1",
        "machineId=fixture&projectId=%2Fhome%2Fcanary",
    ] {
        let path = format!("/v1/ingest/ahub/execution/cursor?{query}");
        let (status, answer) = call(&app, &token, "GET", &path, None).await;
        assert_refused(status, &answer, "invalid_cursor_scope");
    }
}

#[tokio::test]
async fn fifteen_synthetic_rows_store_eight_and_replay_one() {
    let dir = tempfile::tempdir().unwrap();
    opt_in(dir.path());
    let (app, token) = app(dir.path());
    let rows = [
        row(1, json!({})),
        row(1, json!({})),
        row(1, json!({"state": "fail"})),
        row(2, json!({"goal": 2})),
        row(3, json!({"owner": 9})),
        row(4, json!({"head": 2})),
        row(5, json!({"environment": 2})),
        row(6, json!({"state": "lost", "tokens": null})),
        row(7, json!({"state": "fail"})),
        row(8, json!({"state": "fail"})),
        row(9, json!({"privacy": "private"})),
        row(10, json!({"privacy": "unknown"})),
        row(11, json!({"prompt": "canary"})),
        row(12, json!({"mode": "canary"})),
        row(13, json!({"tokens": false})),
    ];
    let mut tally = std::collections::BTreeMap::new();
    for row in &rows {
        let (status, answer) = call(&app, &token, "POST", PATH, Some(bundle(json!([row])))).await;
        assert!(!answer.to_string().contains("canary"));
        let result = match (status, &answer["error"], &answer["uploaded"]) {
            (StatusCode::OK, _, uploaded) if uploaded == 1 => "stored",
            (StatusCode::OK, _, _) if answer["deduped"] == 1 => "replayed",
            (StatusCode::CONFLICT, code, _) if code == "entry_conflict" => "conflict",
            (StatusCode::BAD_REQUEST, code, _) if code == "invalid_execution_bundle" => "refused",
            other => panic!("unexpected answer {other:?}"),
        };
        *tally.entry(result).or_insert(0) += 1;
    }
    assert_eq!(
        tally,
        [
            ("conflict", 1),
            ("refused", 5),
            ("replayed", 1),
            ("stored", 8)
        ]
        .into()
    );
    assert!(!on_disk(dir.path(), "canary"));
    // The canonical bytes of the first row, which the altered replay left alone.
    let first = format!(
        r#"{{"epoch":"{EPOCH}","offset":1,"task":1,"goal":1,"owner":1,"attempt":1,"head":1,"verifier":1,"environment":1,"mode":"single","state":"pass","ms":100,"tokens":10,"privacy":"public"}}"#
    );
    assert!(on_disk(dir.path(), &first));
    assert!(!on_disk(dir.path(), &first.replace("pass", "fail")));
    assert!(on_disk(
        dir.path(),
        r#""state":"lost","ms":100,"tokens":null"#
    ));
    // All eight originals are still there.
    let originals: Vec<_> = [&rows[0]].into_iter().chain(&rows[3..10]).collect();
    let (_, answer) = call(&app, &token, "POST", PATH, Some(bundle(json!(originals)))).await;
    assert_eq!(
        (&answer["uploaded"], &answer["deduped"]),
        (&json!(0), &json!(8))
    );
}

#[tokio::test]
async fn a_refused_or_conflicting_row_keeps_the_batch_and_the_cursor_out() {
    let dir = tempfile::tempdir().unwrap();
    opt_in(dir.path());
    let (app, token) = app(dir.path());
    let send = |rows, expected: serde_json::Value, next: &str| {
        let mut body = bundle(rows);
        body["cursor"] = json!({"expected": expected, "next": next});
        call(&app, &token, "POST", PATH, Some(body))
    };
    let (status, _) = send(json!([row(1, json!({}))]), json!(null), "c1").await;
    assert_eq!(status, StatusCode::OK);

    let missing = |key: &str| {
        let mut row = row(2, json!({}));
        row.as_object_mut().unwrap().remove(key);
        row
    };
    let mut refused = vec![
        missing("ms"),
        missing("tokens"),
        missing("privacy"),
        missing("head"),
    ];
    refused.extend(
        [
            json!({"task": 0}),
            json!({"task": 2147483649_u64}),
            json!({"task": 1.0}),
            json!({"task": "1"}),
            json!({"head": null}),
            json!({"ms": 0}),
            json!({"offset": -1}),
            json!({"offset": u64::MAX}),
            json!({"epoch": "/home/canary/run.log"}),
            json!({"log": "canary"}),
            json!({"path": "/home/canary"}),
            json!({"mode": {"single": null}}),
            json!({"state": {"pass": null}}),
            json!({"privacy": {"public": null}}),
            json!({"privacy": ["public"]}),
        ]
        .map(|change| row(2, change)),
    );
    // The fields in order, without their names.
    refused.push(json!([
        EPOCH, 2, 1, 1, 1, 2, 1, 1, 1, "single", "pass", 100, 10, "public"
    ]));
    for bad in refused {
        let label = bad.to_string();
        let (status, answer) = send(json!([row(3, json!({})), bad]), json!("c1"), "c2").await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{label}");
        assert_refused(status, &answer, "invalid_execution_bundle");
    }
    let mut positional = bundle(json!([row(3, json!({}))]));
    positional["cursor"] = json!(["c1", "c2"]);
    let whole = json!([SCHEMA, "fixture", "demo", [row(3, json!({}))], null]);
    let mut null = bundle(json!([row(3, json!({}))]));
    null["cursor"] = json!(null);
    let mut bodies = vec![positional, whole, null];
    for path in [
        "/home/canary/project",
        "C:\\canary\\project",
        "canary notes",
    ] {
        let mut body = bundle(json!([row(3, json!({}))]));
        body["projectId"] = json!(path);
        body["cursor"] = json!({"expected": null, "next": "c1"});
        bodies.push(body);
    }
    for body in bodies {
        let (status, answer) = call(&app, &token, "POST", PATH, Some(body)).await;
        assert_refused(status, &answer, "invalid_execution_bundle");
    }
    assert!(!on_disk(dir.path(), "canary"));
    for next in ["", "/home/canary", "two words", &"c".repeat(513)] {
        let (status, _) = send(json!([row(3, json!({}))]), json!("c1"), next).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let altered = json!([row(3, json!({})), row(1, json!({"head": 2}))]);
    let (status, answer) = send(altered, json!("c1"), "c2").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(answer["error"], "entry_conflict");
    let (status, answer) = send(json!([row(3, json!({}))]), json!("c0"), "c2").await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(answer["error"], "cursor_conflict");
    assert!(answer["cause"].is_string() && answer["next"].is_string());
    // The attempt is its own identity: moving it to a free offset is a conflict, whatever
    // the head, and another verifier makes it another attempt.
    for (change, expected) in [
        (json!({"offset": 50}), StatusCode::CONFLICT),
        (json!({"offset": 50, "head": 2}), StatusCode::CONFLICT),
        (json!({"offset": 50, "verifier": 2}), StatusCode::OK),
    ] {
        let body = bundle(json!([row(1, change)]));
        let (status, answer) = call(&app, &token, "POST", PATH, Some(body)).await;
        assert_eq!(status, expected, "{answer}");
    }
    let (_, state) = call(&app, &token, "GET", CURSOR, None).await;
    assert_eq!(state["cursor"], "c1");

    // Offset 3 is still free. The largest integer and missing measurements are accepted.
    let edge = row(
        3,
        json!({"task": 2147483648_u64, "ms": null, "tokens": null}),
    );
    // So is the longest cursor, with every punctuation mark the contract allows.
    let longest = format!("A.z_0:9=-{}", "c".repeat(503));
    let (status, answer) = send(json!([edge]), json!("c1"), &longest).await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["uploaded"], 1);
    let (_, state) = call(&app, &token, "GET", CURSOR, None).await;
    assert_eq!(state["cursor"], longest);
}

#[tokio::test]
async fn execution_bundles_pass_the_envelope_checks_of_the_event_route() {
    let dir = tempfile::tempdir().unwrap();
    opt_in(dir.path());
    let policy =
        asrv_index::ScreenPolicy::new(&["denied-literal", "0123456789abcdef0123456789abcdef"], &[])
            .unwrap();
    let (app, token) = app_with_policy(dir.path(), policy);
    for change in [
        json!({"machineId": "denied-literal"}),
        json!({"projectId": "denied-literal"}),
        json!({"cursor": {"expected": null, "next": "denied-literal"}}),
    ] {
        let mut body = bundle(json!([row(1, json!({}))]));
        for (key, value) in change.as_object().unwrap() {
            body[key] = value.clone();
        }
        let (status, answer) = call(&app, &token, "POST", PATH, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(answer["error"], "ingest_envelope_screened");
        assert!(!answer.to_string().contains("denied-literal"));
    }
    // A denied epoch belongs to a row, so the row is refused and not the envelope.
    let denied = "0123456789abcdef0123456789abcdef";
    let rows = json!([row(1, json!({})), row(2, json!({"epoch": denied}))]);
    let (status, answer) = call(&app, &token, "POST", PATH, Some(bundle(rows))).await;
    assert_refused(status, &answer, "invalid_execution_bundle");
    for change in [
        json!({"schema": "asrv.ahub-execution/v2"}),
        json!({"extra": 1}),
        json!({"rows": vec![row(1, json!({})); 501]}),
    ] {
        let mut body = bundle(json!([]));
        for (key, value) in change.as_object().unwrap() {
            body[key] = value.clone();
        }
        let (status, answer) = call(&app, &token, "POST", PATH, Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(answer["error"], "invalid_execution_bundle");
    }
    // A key bound to one machine cannot write or read for another.
    let bound = crate::rotate_token(dir.path(), "other", Some("other"), None)
        .unwrap()
        .token
        .unwrap();
    let body = bundle(json!([row(1, json!({}))]));
    for (method, path, body) in [("POST", PATH, Some(body)), ("GET", CURSOR, None)] {
        let (status, answer) = call(&app, &bound, method, path, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(answer["error"], "machine_forbidden");
    }
    assert!(!on_disk(dir.path(), EPOCH));
}

#[tokio::test]
async fn a_tightened_policy_lets_a_stream_move_past_its_stored_cursor() {
    let dir = tempfile::tempdir().unwrap();
    opt_in(dir.path());
    SqliteStorageBackend::open(dir.path())
        .unwrap()
        .ingest_ahub_executions(
            &asrv_storage::AhubExecutionIngest {
                machine_id: "fixture",
                project_id: "demo",
                rows: &[],
                cursor: Some(asrv_storage::AhubCursorAdvance {
                    expected: None,
                    next: "denied-literal",
                }),
            },
            100,
        )
        .unwrap();
    let policy = asrv_index::ScreenPolicy::new(&["denied-literal", "race"], &[]).unwrap();
    let (app, token) = app_with_policy(dir.path(), policy);
    // `race` is a fixed value of the contract, not caller text.
    let mut body = bundle(json!([row(1, json!({"mode": "race"}))]));
    body["cursor"] = json!({"expected": "denied-literal", "next": "c2"});
    let (status, answer) = call(&app, &token, "POST", PATH, Some(body.clone())).await;
    assert_eq!((status, &answer["uploaded"]), (StatusCode::OK, &json!(1)));
    let (_, state) = call(&app, &token, "GET", CURSOR, None).await;
    assert_eq!(state["cursor"], "c2");
    // Now stale: the usual conflict, still without the value.
    let (status, answer) = call(&app, &token, "POST", PATH, Some(body)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(answer["error"], "cursor_conflict");
    assert!(!answer.to_string().contains("denied-literal"));
}

//! The synthetic hub page is the output of exportEvents in agent-hub v0.64.0
//! (0b2dd70a397bf73fc44c9679a8996d7b8eae025a). All timestamps deliberately tie.

use super::*;
use serde_json::Value;
use tower::ServiceExt;

const PROJECT: &str = "example/demo";
const URL: &str = "/v1/export/adec-dataset?projectId=example%2Fdemo";
const HUB: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.64.0-routes.jsonl");
const ADEC: &str = include_str!("../../../asrv-cli/tests/fixtures/adec-v0.3.1-first.jsonl");
const GOLDEN: &str = include_str!("../../../asrv-cli/tests/fixtures/adec-dataset.jsonl");

fn app(dir: &std::path::Path) -> (Router, String, Arc<RwLock<asrv_index::ScreenPolicy>>) {
    app_with_storage(dir, Arc::new(SqliteStorageBackend::open(dir).unwrap()))
}

fn app_with_storage(
    dir: &std::path::Path,
    storage: Arc<dyn asrv_storage::StorageBackend>,
) -> (Router, String, Arc<RwLock<asrv_index::ScreenPolicy>>) {
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let policy = Arc::new(RwLock::new(asrv_index::ScreenPolicy::default()));
    let app = router(AppState {
        data_dir: dir.into(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::clone(&policy),
        storage,
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token, policy)
}

async fn request(
    app: &Router,
    token: &str,
    url: &str,
    body: Option<Value>,
    expected: StatusCode,
) -> Value {
    let request = axum::http::Request::builder()
        .method(if body.is_some() { "POST" } else { "GET" })
        .uri(url)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body.map_or_else(Body::empty, |v| Body::from(v.to_string())))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, expected, "{value}");
    value
}

fn pinned_rows() -> Vec<Value> {
    let mut rows: Vec<Value> = HUB
        .lines()
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    let trailer = rows.pop().unwrap();
    assert_eq!(trailer["exported"], rows.len());
    assert_eq!(trailer["complete"], true);
    rows
}

fn hub_rows() -> Vec<Value> {
    let mut rows = pinned_rows();
    // The pinned excerpt starts at acceptance. Model a complete history at
    // the same offsets without changing the upstream fixture.
    for row in &mut rows {
        if row["event"] == "accepted" {
            row["event"] = json!("proposed");
            row["state"] = json!("proposed");
        }
    }
    rows
}

fn shadow(id: u8) -> Value {
    let mut row: Value = serde_json::from_str(ADEC.lines().nth(1).unwrap()).unwrap();
    row["id"] = id.to_string().repeat(32).into();
    row["pii"] = false.into();
    row
}

fn outcome(id: u8, label: &str) -> Value {
    json!({"v":1,"kind":"outcome","id":id.to_string().repeat(32),
        "at":"2026-12-15T10:05:00.000Z","pii":false,"label":label})
}

async fn ingest(
    app: &Router,
    token: &str,
    source: &str,
    machine: &str,
    project: &str,
    rows: Vec<Value>,
) {
    let bundle = json!({"machineId":machine,"projectId":project,"rows":rows});
    let result = request(
        app,
        token,
        &format!("/v1/ingest/{source}"),
        Some(bundle),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        result["uploaded"].as_u64().unwrap() + result["deduped"].as_u64().unwrap(),
        rows.len() as u64
    );
}

#[tokio::test]
async fn adec_dataset_requires_a_collected_start_even_for_explicit_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    ingest(&app, &token, "ahub", "fixture", PROJECT, pinned_rows()).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(3), outcome(3, "failed")],
    )
    .await;
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn ahub_invalid_losses_leave_the_cursor_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, policy) = app(dir.path());
    let epoch = "a".repeat(32);
    let denied = "c".repeat(32);
    *policy.write().await = asrv_index::ScreenPolicy::new(&[], &[&denied]).unwrap();
    for loss in [
        json!({"epoch":epoch,"from":10,"to":10}),
        json!({"epoch":epoch,"from":10,"to":9}),
        json!({"epoch":epoch,"from":10,"to":u64::MAX}),
        json!({"epoch":"invalid","from":10,"to":11}),
        json!({"epoch":epoch,"from":10,"to":11,"extra":"unsupported"}),
        json!({"epoch":denied,"from":10,"to":11}),
    ] {
        let result = request(
            &app,
            &token,
            "/v1/ingest/ahub",
            Some(json!({
                "machineId":"fixture","projectId":PROJECT,"rows":[],"losses":[loss],
                "cursor":{"expected":null,"next":"uncommitted"}
            })),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(!result.to_string().contains(&denied));
    }
    // Derived losses must meet the same envelope and offset bounds.
    for (stream, offset) in [(&denied, 0), (&epoch, i64::MAX)] {
        let mut row = hub_rows().remove(0);
        row["epoch"] = json!(stream);
        row["offset"] = json!(offset);
        row["turnId"] = json!("TOKEN = fixture-secret-value");
        let result = request(
            &app,
            &token,
            "/v1/ingest/ahub",
            Some(
                json!({"machineId":"fixture","projectId":PROJECT,"rows":[row],
                "cursor":{"expected":null,"next":"uncommitted"}}),
            ),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(!result.to_string().contains(&denied));
    }
    let state = request(
        &app,
        &token,
        "/v1/ingest/ahub/cursor?machineId=fixture&projectId=example%2Fdemo",
        None,
        StatusCode::OK,
    )
    .await;
    assert!(state["cursor"].is_null());
}

#[tokio::test]
async fn adec_dataset_withholds_only_routes_crossing_a_loss_in_the_same_stream() {
    for late in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app(dir.path());
        check_loss_scope(&app, &token, late).await;
    }
}

#[cfg(feature = "postgres")]
fn postgres_storage(url: &str) -> Arc<dyn asrv_storage::StorageBackend> {
    let schema = format!(
        "asrv_test_{}",
        hex::encode(getrandom::u64().unwrap().to_le_bytes())
    );
    Arc::new(asrv_storage::PostgresStorageBackend::connect(url, &schema).unwrap())
}

#[cfg(feature = "postgres")]
fn postgres_app(url: &str) -> (tempfile::TempDir, Router, String) {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app_with_storage(dir.path(), postgres_storage(url));
    (dir, app, token)
}

#[cfg(feature = "postgres")]
#[test]
fn adec_dataset_postgres_loss_scope() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    // Drop the synchronous PostgreSQL pool outside the request runtime.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let storage = postgres_storage(&url);
    runtime.block_on(check_screened_task_losses(&storage));
    for late in [false, true] {
        let (_dir, app, token) = postgres_app(&url);
        runtime.block_on(check_loss_scope(&app, &token, late));
    }
    for lost in [false, true] {
        let (_dir, app, token) = postgres_app(&url);
        runtime.block_on(check_pre_route_rework(&app, &token, lost));
    }
}

#[tokio::test]
async fn adec_dataset_screened_tasks_leave_only_offset_losses() {
    let dir = tempfile::tempdir().unwrap();
    let storage: Arc<dyn asrv_storage::StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    check_screened_task_losses(&storage).await;
}

async fn check_screened_task_losses(storage: &Arc<dyn asrv_storage::StorageBackend>) {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app_with_storage(dir.path(), Arc::clone(storage));
    let rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1 || r["taskId"] == 3)
        .collect();
    let mut hidden = rows[0].clone();
    let epoch = hidden["epoch"].as_str().unwrap().to_owned();
    ingest(&app, &token, "ahub", "fixture", PROJECT, rows).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(1), shadow(3), outcome(3, "failed")],
    )
    .await;
    let control = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(control[0]["outcomeLabel"], "completed_first_pass");
    assert_eq!(control[1]["outcomeLabel"], "failed");

    hidden["event"] = json!("reopened");
    hidden["state"] = json!("in_progress");
    hidden["offset"] = json!(4000);
    hidden["turnId"] = json!("TOKEN = fixture-secret-value");
    let mut second = hidden.clone();
    second["offset"] = json!(4010);
    let counts = request(
        &app,
        &token,
        "/v1/ingest/ahub",
        Some(
            json!({"machineId":"fixture","projectId":PROJECT,"rows":[hidden,second],
            "cursor":{"expected":null,"next":"after-screening"}}),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(counts["droppedSecret"], 2);
    assert_eq!(counts["uploaded"], 0);
    assert!(!counts.to_string().contains("fixture-secret-value"));
    // The range is stream-wide, including routes with explicit outcomes and no approval.
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
    let storage = Arc::clone(storage);
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            storage
                .ahub_cursor("fixture", &format!("ahub:{PROJECT}"))
                .unwrap()
                .as_deref(),
            Some("after-screening")
        );
        assert_eq!(
            storage.ahub_losses(PROJECT).unwrap(),
            [4000, 4010].map(|from| (
                "fixture".into(),
                asrv_storage::AhubLoss {
                    epoch: epoch.clone(),
                    from,
                    to: from + 1
                }
            ))
        );
        assert!(
            storage
                .ahub_route_rows(PROJECT)
                .unwrap()
                .iter()
                .all(|r| r.offset < 4000)
        );
    })
    .await
    .unwrap();
}

async fn check_loss_scope(app: &Router, token: &str, late: bool) {
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1)
        .collect();
    rows[0]["event"] = json!("backlogged");
    rows[0]["state"] = json!("backlog");
    let epoch = rows[0]["epoch"].clone();
    let start = rows[0]["offset"].as_u64().unwrap();
    let route = rows[1]["offset"].as_u64().unwrap();
    let approved = rows[3]["offset"].as_u64().unwrap();
    let mut confirmation = rows[3].clone();
    confirmation["event"] = json!("merge observed");
    ingest(app, token, "ahub", "fixture", PROJECT, rows).await;
    ingest(app, token, "adec", "fixture", PROJECT, vec![shadow(1)]).await;
    let control = request(app, token, URL, None, StatusCode::OK).await;
    assert_eq!(control[0]["outcomeLabel"], "completed_first_pass");

    let gap = if late {
        json!({"epoch":epoch,"from":approved+1,"to":approved+2})
    } else {
        json!({"epoch":epoch,"from":route+1,"to":approved})
    };
    for (machine, project, losses) in [
        ("other", PROJECT, json!([gap])),
        ("fixture", "other/project", json!([gap])),
        (
            "fixture",
            PROJECT,
            json!([
                {"epoch":"b".repeat(32),"from":route+1,"to":approved},
                {"epoch":epoch,"from":0,"to":start}
            ]),
        ),
    ] {
        request(
            app,
            token,
            "/v1/ingest/ahub",
            Some(json!({"machineId":machine,"projectId":project,"rows":[],"losses":losses})),
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            request(app, token, URL, None, StatusCode::OK).await,
            control
        );
    }
    for _ in 0..2 {
        request(
            app,
            token,
            "/v1/ingest/ahub",
            Some(json!({"machineId":"fixture","projectId":PROJECT,"rows":[],"losses":[gap]})),
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            request(app, token, URL, None, StatusCode::OK).await,
            json!([])
        );
    }
    // A later approved state cannot recover the review history inside the gap.
    confirmation["offset"] = json!(approved + 2);
    ingest(app, token, "ahub", "fixture", PROJECT, vec![confirmation]).await;
    assert_eq!(
        request(app, token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_withholds_later_routes_when_pre_route_rework_is_lost() {
    for lost in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app(dir.path());
        check_pre_route_rework(&app, &token, lost).await;
    }
}

async fn check_pre_route_rework(app: &Router, token: &str, lost: bool) {
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 2)
        .collect();
    // Replace the reopening with a second route. Only the change request
    // between reviews shows that these are two distinct rounds.
    let mut later = rows[1].clone();
    later["offset"] = rows[4]["offset"].clone();
    later["adecId"] = "3".repeat(32).into();
    later["turnId"] = "later".into();
    rows[4] = later;
    let mut losses = Vec::new();
    if lost {
        let change = rows.remove(3);
        assert_eq!(change["event"], "changes_requested");
        losses.push(json!({
            "epoch":change["epoch"],"from":change["offset"],"to":rows[3]["offset"]
        }));
    }
    request(
        app,
        token,
        "/v1/ingest/ahub",
        Some(json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,"losses":losses})),
        StatusCode::OK,
    )
    .await;
    ingest(
        app,
        token,
        "adec",
        "fixture",
        PROJECT,
        vec![shadow(2), shadow(3)],
    )
    .await;
    let result = request(app, token, URL, None, StatusCode::OK).await;
    if lost {
        assert_eq!(result, json!([]));
    } else {
        let routes = result.as_array().unwrap();
        assert_eq!(routes.len(), 2);
        for row in routes {
            assert_eq!(row["outcomeLabel"], "completed_after_rework");
        }
    }
}

#[tokio::test]
async fn adec_dataset_matches_golden_after_replay_and_respects_active_policy() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, policy) = app(dir.path());
    let mut rows: Vec<_> = (1..=8).map(shadow).collect();
    rows[1]["alias"] = "review/large".into();
    rows[1]["margin"] = json!(0.75);
    rows[1].as_object_mut().unwrap().remove("effort");
    let mut decision: Value = serde_json::from_str(ADEC.lines().next().unwrap()).unwrap();
    decision["id"] = "9".repeat(32).into();
    decision["questionId"] = "ahub.task-model".into();
    decision["pii"] = false.into();
    rows.extend([
        decision,
        outcome(3, "failed"),
        outcome(4, "retried"),
        outcome(5, "failed"),
        outcome(6, "retried"),
        outcome(8, "completed"),
    ]);
    let golden: Vec<Value> = GOLDEN
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    for _ in 0..2 {
        ingest(&app, &token, "ahub", "fixture", PROJECT, hub_rows()).await;
        ingest(&app, &token, "adec", "fixture", PROJECT, rows.clone()).await;
        let exported = request(&app, &token, URL, None, StatusCode::OK).await;
        assert_eq!(exported, json!(golden));
    }
    // Even values admitted under an older policy are screened again on export.
    *policy.write().await = asrv_index::ScreenPolicy::new(&["review/large"], &["fast"]).unwrap();
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_requires_owner_and_one_project_and_never_joins_across_scopes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let machine = crate::rotate_token(dir.path(), "collector", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    request(&app, &machine, URL, None, StatusCode::FORBIDDEN).await;
    for url in [
        "/v1/export/adec-dataset",
        "/v1/export/adec-dataset?projectId=one&projectId=two",
    ] {
        request(&app, &token, url, None, StatusCode::BAD_REQUEST).await;
    }
    ingest(&app, &token, "ahub", "fixture", PROJECT, hub_rows()).await;
    ingest(
        &app,
        &token,
        "adec",
        "fixture",
        "example/other",
        vec![shadow(1)],
    )
    .await;
    ingest(&app, &token, "adec", "other", PROJECT, vec![shadow(2)]).await;
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_counts_transitions_into_review_and_respects_task_id_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let mut rows: Vec<_> = hub_rows()
        .into_iter()
        .filter(|r| r["taskId"] == 1)
        .collect();
    let mut again = rows[0].clone();
    again["event"] = json!("accepted");
    again["state"] = json!("in_progress");
    again["offset"] = json!(9997);
    let mut review = rows[2].clone();
    review["offset"] = json!(9998);
    rows[3]["offset"] = json!(9999);
    rows.extend([again, review]);
    ingest(&app, &token, "ahub", "fixture", PROJECT, rows.clone()).await;
    ingest(&app, &token, "adec", "fixture", PROJECT, vec![shadow(1)]).await;
    let result = request(&app, &token, URL, None, StatusCode::OK).await;
    assert_eq!(result[0]["outcomeLabel"], "completed_after_rework");
    let mut reset = rows[0].clone();
    reset["offset"] = json!(10000);
    reset["event"] = "proposed".into();
    reset["state"] = "proposed".into();
    let mut approval = rows[3].clone();
    approval["offset"] = json!(10001);
    ingest(
        &app,
        &token,
        "ahub",
        "fixture",
        PROJECT,
        vec![reset, approval],
    )
    .await;
    assert_eq!(
        request(&app, &token, URL, None, StatusCode::OK).await,
        json!([])
    );
}

#[tokio::test]
async fn adec_dataset_skips_incomplete_private_ambiguous_or_unreviewed_evidence() {
    for case in [
        "legacy",
        "private",
        "pii",
        "no-task",
        "ambiguous",
        "unknown-privacy",
        "bad-alias",
        "bad-effort",
        "bad-policy",
        "no-review",
        "bad-margin",
        "cancelled",
        "reopened",
        "other-epoch",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app(dir.path());
        let mut rows: Vec<_> = hub_rows()
            .into_iter()
            .filter(|r| r["taskId"] == 1)
            .collect();
        let mut proposal = shadow(1);
        match case {
            "legacy" => {
                rows[0]
                    .as_object_mut()
                    .unwrap()
                    .retain(|k, _| !matches!(k.as_str(), "state" | "event" | "class"));
            }
            "private" => rows[1]["private"] = true.into(),
            "pii" => proposal["pii"] = true.into(),
            "no-task" => rows[1]["taskId"] = Value::Null,
            "ambiguous" => {
                let mut other = rows[1].clone();
                other["offset"] = json!(9999);
                other["taskId"] = json!(21);
                rows.push(other);
            }
            "unknown-privacy" => proposal["pii"] = Value::Null,
            "bad-alias" => proposal["alias"] = "invalid+alias".into(),
            "bad-effort" => proposal["effort"] = "high.effort".into(),
            "bad-policy" => proposal["policyId"] = "a".repeat(51).into(),
            "no-review" => {
                rows.pop();
            }
            "bad-margin" => proposal["margin"] = json!(1.01),
            "cancelled" => {
                rows[3]["event"] = "cancelled".into();
                rows[3]["state"] = "cancelled".into();
            }
            "reopened" => {
                let mut reopen = rows[3].clone();
                reopen["offset"] = json!(9999);
                reopen["event"] = "reopened".into();
                reopen["state"] = "in_progress".into();
                rows.push(reopen);
            }
            "other-epoch" => rows[3]["epoch"] = "b".repeat(32).into(),
            _ => unreachable!(),
        }
        ingest(&app, &token, "ahub", "fixture", PROJECT, rows).await;
        ingest(&app, &token, "adec", "fixture", PROJECT, vec![proposal]).await;
        assert_eq!(
            request(&app, &token, URL, None, StatusCode::OK).await,
            json!([]),
            "{case}"
        );
    }
}

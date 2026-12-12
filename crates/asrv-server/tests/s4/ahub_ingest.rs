//! `POST /v1/ingest/ahub` round trips rows exported by agent-hub v0.58.0 and v0.62.0.

use tower::ServiceExt;

use super::*;

const PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-page.jsonl");
const V062_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl");
const PROJECT: &str = "local:0123456789abcdef";

async fn call(
    app: &Router,
    token: &str,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn app(dir: &std::path::Path) -> (Router, String) {
    app_with_policy(dir, asrv_index::ScreenPolicy::default())
}

fn app_with_policy(dir: &std::path::Path, policy: asrv_index::ScreenPolicy) -> (Router, String) {
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorageBackend::open(dir).unwrap());
    let app = router(AppState {
        data_dir: dir.to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(policy)),
        storage,
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token)
}

fn rows() -> (Vec<serde_json::Value>, serde_json::Value) {
    let mut lines: Vec<serde_json::Value> = PAGE
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let trailer = lines.pop().unwrap();
    (lines, trailer)
}

fn v062_rows() -> (Vec<serde_json::Value>, serde_json::Value) {
    let mut lines: Vec<serde_json::Value> = V062_PAGE
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let trailer = lines.pop().unwrap();
    (lines, trailer)
}

#[tokio::test]
async fn ahub_rows_round_trip_with_attribution_and_fence_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (rows, trailer) = rows();
    let cursor_path = format!("/v1/ingest/ahub/cursor?machineId=fixture&projectId={PROJECT}");
    let (status, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state["cursor"], serde_json::Value::Null);

    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,
        "cursor":{"expected":null,"next":trailer["nextCursor"]}});
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 4);
    let (_, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(state["cursor"], trailer["nextCursor"]);

    // Replaying from the old cursor is fenced; without a cursor it dedupes.
    let (status, _) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let mut replay = bundle.clone();
    replay.as_object_mut().unwrap().remove("cursor");
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(replay.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(4))
    );

    // A changed row at the same stream position is refused.
    replay["rows"][1]["usage"]["tokens"] = json!(1);
    let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(replay)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "entry_conflict");
}

#[tokio::test]
async fn ahub_v062_optional_fields_round_trip_and_dedupe() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (rows, _) = v062_rows();
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ahub",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(2));
    assert_eq!(counts["deduped"].as_u64(), Some(0));

    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(0));
    assert_eq!(counts["deduped"].as_u64(), Some(2));
}

#[tokio::test]
async fn ahub_v062_provider_and_served_model_are_screened() {
    for (field, value) in [
        ("provider", format!("ghp_{}", "a".repeat(30))),
        ("servedModel", format!("sk-{}", "a".repeat(24))),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token) = app(dir.path());
        let (mut rows, _) = v062_rows();
        rows[1][field] = json!(value);
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(counts["droppedSecret"], 1);
        assert_eq!(counts["uploaded"], 1);
    }
}

#[tokio::test]
async fn ahub_ingest_refuses_text_foreign_projects_bad_epochs_and_other_machines() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (old_rows, _) = rows();
    let mut with_text = old_rows.clone();
    with_text[0]["body"] = json!("event prose");
    let mut foreign = old_rows.clone();
    foreign[0]["projectId"] = json!("local:other");
    let mut epoch = old_rows.clone();
    epoch[0]["epoch"] = json!("session-1");
    let mut schema = old_rows.clone();
    schema[0]["schema"] = json!("agent-hub.events-export/v2");
    for rows in [with_text, foreign, epoch, schema] {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }

    let (v062, _) = v062_rows();
    let mut invalid_event = v062.clone();
    invalid_event[0]["event"] = json!("arbitrary event text");
    let mut invalid_state = v062.clone();
    invalid_state[0]["state"] = json!("finished");
    let mut invalid_class = v062.clone();
    invalid_class[0]["class"] = json!("unknown");
    let mut invalid_provider = v062.clone();
    invalid_provider[1]["provider"] = json!("not a label");
    let mut invalid_served_model = v062.clone();
    invalid_served_model[1]["servedModel"] = json!("m".repeat(161));
    let mut wrong_task_field = v062.clone();
    wrong_task_field[0]["provider"] = json!("synthetic-provider");
    let mut wrong_usage_field = v062.clone();
    wrong_usage_field[1]["class"] = json!("implement");
    let pii_rows = old_rows.clone();
    let mut pii_cases = Vec::new();
    for (field, value) in [
        ("event", json!("done")),
        ("state", json!("approved")),
        ("class", json!("implement")),
        ("provider", json!("synthetic-provider")),
        ("servedModel", json!("synthetic-model-1")),
    ] {
        let mut pii = pii_rows.clone();
        pii[3][field] = value;
        pii_cases.push(pii);
    }
    for rows in [
        invalid_event,
        invalid_state,
        invalid_class,
        invalid_provider,
        invalid_served_model,
        wrong_task_field,
        wrong_usage_field,
    ]
    .into_iter()
    .chain(pii_cases)
    {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }
    let machine = crate::rotate_token(dir.path(), "machine-one", Some("machine-one"), None)
        .unwrap()
        .token
        .unwrap();
    let bundle = json!({"machineId":"machine-two","projectId":PROJECT,"rows":old_rows.clone()});
    let (status, body) = call(&app, &machine, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "machine_forbidden");

    let mut secret = old_rows.clone();
    secret[1]["turnId"] = json!("TOKEN = fixture-secret-value");
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":secret});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counts["droppedSecret"], 1);
    assert_eq!(counts["uploaded"], 3);
}

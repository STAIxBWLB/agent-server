//! `POST /v1/ingest/ahub` round trips rows exported by agent-hub v0.58.0 and v0.62.0.

use tower::ServiceExt;

use super::*;

const PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-page.jsonl");
const V062_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl");
const ADEC_PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-adec-route-page.jsonl");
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

fn adec_rows() -> Vec<serde_json::Value> {
    let mut lines: Vec<serde_json::Value> = ADEC_PAGE
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    lines.pop().unwrap();
    lines
}

#[tokio::test]
async fn ahub_adec_route_fields_round_trip_and_dedupe() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let rows = adec_rows();
    assert_eq!(rows[0]["adecApplied"], json!(true));
    assert!(rows[1].get("adecId").is_some() && rows[1].get("adecApplied").is_none());
    assert!(rows[2].get("adecId").is_none());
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
    assert_eq!(counts["uploaded"].as_u64(), Some(3));
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"].as_u64(), Some(0));
    assert_eq!(counts["deduped"].as_u64(), Some(3));
}

#[tokio::test]
async fn ahub_adec_route_fields_are_refused_out_of_contract() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let rows = adec_rows();
    let (v062, _) = v062_rows();
    let mut cases = Vec::new();
    let mut unknown = rows.clone();
    unknown[0]["adecMargin"] = json!(1);
    cases.push(unknown);
    for bad in [
        json!("0123456789ABCDEF0123456789ABCDEF"),
        json!("0123456789abcdef"),
        json!("0123456789abcdef0123456789abcdefaa"),
        json!("g123456789abcdef0123456789abcdef"),
        json!(7),
    ] {
        let mut malformed = rows.clone();
        malformed[0]["adecId"] = bad;
        cases.push(malformed);
    }
    let mut applied_alone = rows.clone();
    applied_alone[2]["adecApplied"] = json!(false);
    cases.push(applied_alone);
    let mut applied_text = rows.clone();
    applied_text[0]["adecApplied"] = json!("true");
    cases.push(applied_text);
    for index in [0, 1] {
        let mut other_kind = v062.clone();
        other_kind[index]["adecId"] = json!("0123456789abcdef0123456789abcdef");
        cases.push(other_kind);
        let mut other_kind = v062.clone();
        other_kind[index]["adecId"] = json!("0123456789abcdef0123456789abcdef");
        other_kind[index]["adecApplied"] = json!(true);
        cases.push(other_kind);
    }
    let mut pii_id = rows.clone();
    pii_id[1]["pii"] = json!(true);
    cases.push(pii_id);
    let mut pii_both = rows.clone();
    pii_both[0]["pii"] = json!(true);
    cases.push(pii_both);
    for rows in cases {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }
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

/// Explicit JSON nulls are read as absent, the same as for the v0.62.0 fields: the row
/// is stored without the key under the hash of the absent form. A null `adecId` still
/// makes a present `adecApplied` an orphan and is refused.
#[tokio::test]
async fn ahub_adec_explicit_nulls_read_as_absent() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let mut rows = adec_rows();
    rows[1]["adecApplied"] = json!(null);
    rows[2]["adecId"] = json!(null);
    rows[2]["adecApplied"] = json!(null);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 3);
    // The fixture without nulls has the same content hashes: a pure dedupe.
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":adec_rows()});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(3))
    );

    let mut orphan = adec_rows();
    orphan[0]["adecId"] = json!(null);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":orphan});
    let (status, body) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(body["error"], "invalid_ahub_bundle");
}

/// #115 AC6 over HTTP: a stored `adecApplied: false` refuses `true`, a changed `adecId`
/// alone is refused, the unchanged original still dedupes, and explicit null behaves
/// exactly like omission, including a flag without an ID.
#[tokio::test]
async fn ahub_adec_http_replay_conflicts_and_dedupes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let push = |rows: Vec<serde_json::Value>| {
        let app = app.clone();
        let token = token.clone();
        async move {
            let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
            call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await
        }
    };
    let mut original = adec_rows()[0].clone();
    original["adecApplied"] = json!(false);
    let (status, counts) = push(vec![original.clone()]).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 1);

    let mut applied = original.clone();
    applied["adecApplied"] = json!(true);
    let mut changed_id = original.clone();
    changed_id["adecId"] = json!("fedcba9876543210fedcba9876543210");
    for changed in [applied, changed_id] {
        let (status, body) = push(vec![changed]).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"], "entry_conflict");
    }
    let (status, counts) = push(vec![original]).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(1))
    );

    // Explicit null and omission store the same row: each form dedupes the other.
    let rows = adec_rows();
    let id_only = rows[1].clone();
    let mut id_null_flag = id_only.clone();
    id_null_flag["adecApplied"] = json!(null);
    let bare = rows[2].clone();
    let mut bare_nulls = bare.clone();
    bare_nulls["adecId"] = json!(null);
    bare_nulls["adecApplied"] = json!(null);
    let (status, counts) = push(vec![id_null_flag.clone(), bare_nulls.clone()]).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 2);
    for rows in [vec![id_only, bare], vec![id_null_flag, bare_nulls]] {
        let (status, counts) = push(rows).await;
        assert_eq!(status, StatusCode::OK, "{counts}");
        assert_eq!(
            (counts["uploaded"].clone(), counts["deduped"].clone()),
            (json!(0), json!(2))
        );
    }

    // A non-null flag without an ID is refused whether the ID is omitted or null.
    for id in [None, Some(json!(null))] {
        let mut orphan = rows[2].clone();
        orphan["adecApplied"] = json!(true);
        if let Some(id) = id {
            orphan["adecId"] = id;
        }
        let (status, body) = push(vec![orphan]).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"], "invalid_ahub_bundle");
    }
}

#[tokio::test]
async fn ahub_adec_id_is_screened() {
    let dir = tempfile::tempdir().unwrap();
    let id = "0123456789abcdef0123456789abcdef";
    let policy = asrv_index::ScreenPolicy::new(&[], &[id]).unwrap();
    let (app, token) = app_with_policy(dir.path(), policy);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":adec_rows()});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/ahub", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["droppedPii"], 1, "{counts}");
    assert_eq!(counts["uploaded"], 2);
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

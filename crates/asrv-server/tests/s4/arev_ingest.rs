//! `POST /v1/ingest/arev` round trips rows exported by agent-review v0.20.1.

use tower::ServiceExt;

use super::*;

const PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/arev-v0.20.1-page.jsonl");
const PROJECT: &str = "github.com/example/demo";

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

#[tokio::test]
async fn arev_rows_round_trip_into_attested_lineage_and_fence_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (rows, trailer) = rows();
    let cursor_path = format!("/v1/ingest/arev/cursor?machineId=fixture&projectId={PROJECT}");
    let (status, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(state["cursor"], serde_json::Value::Null);

    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,
        "cursor":{"expected":null,"next":trailer["nextCursor"]}});
    assert_eq!(
        call(
            &app,
            "wrong",
            "POST",
            "/v1/ingest/arev",
            Some(bundle.clone())
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    let (status, counts) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/arev",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 3);
    let (_, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(state["cursor"], trailer["nextCursor"]);

    // Replaying the same page from the old cursor is fenced; without a cursor it dedupes.
    let (status, _) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/arev",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    let mut replay = bundle.clone();
    replay.as_object_mut().unwrap().remove("cursor");
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/arev", Some(replay)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        (counts["uploaded"].clone(), counts["deduped"].clone()),
        (json!(0), json!(3))
    );

    // The review links to its pull request and head commit, all in the project scope.
    let (status, graph) = call(&app, &token, "GET", "/v1/lineage?ref=review:pkt-1", None).await;
    assert_eq!(status, StatusCode::OK, "{graph}");
    let refs: Vec<_> = graph["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| {
            assert_eq!(node["scope"]["id"], PROJECT);
            node["ref"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(
        refs,
        [
            "review:pkt-1",
            "commit:1111111111111111111111111111111111111111",
            "github.com/example/demo#7"
        ]
    );
    // A record without a pull request links only to its commit.
    let (_, graph) = call(&app, &token, "GET", "/v1/lineage?ref=review:pkt-2", None).await;
    assert_eq!(graph["nodes"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn arev_ingest_refuses_text_foreign_projects_and_other_machines() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token) = app(dir.path());
    let (rows, _) = rows();
    let mut with_text = rows.clone();
    with_text[0]["findings"][0]["text"] = json!("finding prose");
    let mut rationale = rows.clone();
    rationale[1]["rationale"] = json!("resolve prose");
    let mut foreign = rows.clone();
    foreign[0]["projectId"] = json!("github.com/example/other");
    for rows in [with_text, rationale, foreign] {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/arev", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_arev_bundle");
    }
    let machine = crate::rotate_token(dir.path(), "machine-one", Some("machine-one"), None)
        .unwrap()
        .token
        .unwrap();
    let bundle = json!({"machineId":"machine-two","projectId":PROJECT,"rows":rows});
    let (status, body) = call(&app, &machine, "POST", "/v1/ingest/arev", Some(bundle)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "machine_forbidden");

    // Screening drops a secret-shaped row before storage, like other ingest routes.
    let mut secret = rows.clone();
    secret[0]["reviewer"]["model"] = json!("TOKEN = fixture-secret-value");
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":secret});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/arev", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counts["droppedSecret"], 1);
    assert_eq!(counts["uploaded"], 2);
}

#[tokio::test]
async fn arev_refuses_screened_envelope_before_writing() {
    for policy in [
        asrv_index::ScreenPolicy::new(&[], &[PROJECT]).unwrap(),
        asrv_index::ScreenPolicy::new(&[PROJECT], &[]).unwrap(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token) = app_with_policy(dir.path(), policy);
        let (rows, trailer) = rows();
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,"cursor":{"expected":null,"next":trailer["nextCursor"]}});
        let (status, reply) = call(&app, &token, "POST", "/v1/ingest/arev", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(reply["error"], "ingest_envelope_screened");
        assert!(!reply.to_string().contains(PROJECT));
        let (_, state) = call(
            &app,
            &token,
            "GET",
            &format!("/v1/ingest/arev/cursor?machineId=fixture&projectId={PROJECT}"),
            None,
        )
        .await;
        assert!(state["cursor"].is_null());
        let (status, _) = call(&app, &token, "GET", "/v1/lineage?ref=review:pkt-1", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn arev_screens_envelope_identifiers_without_path_heuristics() {
    for (project, expected) in [
        ("github.com/acme/credentials", StatusCode::OK),
        ("github.com/acme/demo.key", StatusCode::OK),
        (
            "github.com/acme/sk-xxxxxxxxxxxxxxxxxxxxxxxx",
            StatusCode::BAD_REQUEST,
        ),
        (
            "github.com/acme/person@example.test",
            StatusCode::BAD_REQUEST,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token) = app_with_policy(dir.path(), asrv_index::ScreenPolicy::default());
        let (mut rows, _) = rows();
        for row in &mut rows {
            row["projectId"] = json!(project);
        }
        let bundle = json!({"machineId":"fixture","projectId":project,"rows":rows});
        let (status, reply) = call(&app, &token, "POST", "/v1/ingest/arev", Some(bundle)).await;
        assert_eq!(status, expected);
        if status == StatusCode::OK {
            assert_eq!(reply["uploaded"], 3);
        } else {
            assert_eq!(reply["error"], "ingest_envelope_screened");
            assert!(!reply.to_string().contains(project));
        }
    }
}

#[tokio::test]
async fn arev_refuses_deny_literals_removed_by_path_normalization() {
    let dir = tempfile::tempdir().unwrap();
    let policy = asrv_index::ScreenPolicy::new(&["secret"], &[]).unwrap();
    let (app, token) = app_with_policy(dir.path(), policy);
    for project in ["acme-secret/../demo", "secret /../y"] {
        let (mut rows, _) = rows();
        for row in &mut rows {
            row["projectId"] = json!(project);
        }
        let input = json!({"machineId":"fixture","projectId":project,"rows":rows});
        let (status, reply) = call(&app, &token, "POST", "/v1/ingest/arev", Some(input)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(reply["error"], "ingest_envelope_screened");
        assert!(!reply.to_string().contains(project));
    }
}

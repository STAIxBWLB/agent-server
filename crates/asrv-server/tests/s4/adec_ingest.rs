//! `POST /v1/ingest/adec` stores rows exported by agent-decide v0.3.1.

use tower::ServiceExt;

use super::*;

const FIRST: &str = include_str!("../../../asrv-cli/tests/fixtures/adec-v0.3.1-first.jsonl");
const RESUME: &str = include_str!("../../../asrv-cli/tests/fixtures/adec-v0.3.1-resume.jsonl");
const PROJECT: &str = "example/demo";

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

fn app(dir: &std::path::Path) -> (Router, String, Arc<dyn StorageBackend>) {
    app_with_policy(dir, asrv_index::ScreenPolicy::default())
}

fn app_with_policy(
    dir: &std::path::Path,
    policy: asrv_index::ScreenPolicy,
) -> (Router, String, Arc<dyn StorageBackend>) {
    let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorageBackend::open(dir).unwrap());
    app_with_storage(dir, policy, storage)
}

fn app_with_storage(
    dir: &std::path::Path,
    policy: asrv_index::ScreenPolicy,
    storage: Arc<dyn StorageBackend>,
) -> (Router, String, Arc<dyn StorageBackend>) {
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let app = router(AppState {
        data_dir: dir.to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(policy)),
        storage: Arc::clone(&storage),
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token, storage)
}

fn page(export: &str) -> (Vec<serde_json::Value>, serde_json::Value) {
    let mut lines: Vec<serde_json::Value> = export
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let trailer = lines.pop().unwrap();
    (lines, trailer)
}

#[tokio::test]
async fn float_replay_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    check_float_replay(&app, &token).await;
}

#[cfg(feature = "postgres")]
#[test]
fn float_replay_postgres() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let schema = format!("asrv_test_{:016x}", getrandom::u64().unwrap());
    let db = asrv_storage::PostgresStorageBackend::connect(&url, &schema).unwrap();
    let (app, token, _) = app_with_storage(dir.path(), Default::default(), Arc::new(db));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(check_float_replay(&app, &token));
}

async fn check_float_replay(app: &Router, token: &str) {
    let (mut adec, _) = page(FIRST);
    let (mut outcomes, _) = page(RESUME);
    adec[0]["labelMass"] = json!(0.18181818181818182);
    for row in &mut adec {
        row["margin"] = json!(0.09090909090909091);
        row["latencyMs"] = json!(0.36363636363636365);
    }
    outcomes[0]["upstreamStatus"] = json!(0.09090909090909091);
    adec.push(outcomes.remove(0));
    let (mut ahub, _) = page(include_str!(
        "../../../asrv-cli/tests/fixtures/ahub-v0.65.0-one-of-eleven.jsonl"
    ));
    let mut spec = ahub[0].clone();
    spec["kind"] = json!("spec_read");
    spec["offset"] = json!(1000);
    spec["specsCoveringCount"] = json!(11);
    spec["specsReadCount"] = json!(1);
    spec["specsReadRatio"] = spec["skillsReadRatio"].clone();
    spec["specsRead"] = spec["skillsRead"].clone();
    spec.as_object_mut()
        .unwrap()
        .retain(|k, _| !k.starts_with("skills"));
    ahub.push(spec);
    for (source, project, rows, field) in [
        ("adec", PROJECT, adec, "model"),
        ("ahub", "local:0123456789abcdef", ahub, "turnId"),
    ] {
        let url = format!("/v1/ingest/{source}");
        let current = json!({"machineId":"fixture","projectId":project,"rows":rows});
        // Values observed with the 0.7.2 production parser, independent of
        // the compatibility code. Seed those exact rows via the real handler.
        let old = current
            .to_string()
            .replace("0.09090909090909091", "0.09090909090909093")
            .replace("0.18181818181818182", "0.18181818181818185")
            .replace("0.36363636363636365", "0.3636363636363637");
        let old: serde_json::Value = serde_json::from_str(&old).unwrap();
        assert_ne!(old, current);
        for (body, count) in [(&old, "uploaded"), (&current, "deduped"), (&old, "deduped")] {
            let (status, result) = call(app, token, "POST", &url, Some(body.clone())).await;
            assert_eq!(status, StatusCode::OK, "{result}");
            assert_eq!(result[count], rows.len());
        }
        let mut changed = current;
        changed["rows"][0][field] = json!("changed");
        let (status, result) = call(app, token, "POST", &url, Some(changed)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(result["error"], "entry_conflict");
    }
}

#[tokio::test]
async fn adec_shadows_round_trip_with_pii_and_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, storage) = app(dir.path());
    let (rows, trailer) = page(FIRST);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,
        "cursor":{"expected":null,"next":trailer["nextCursor"]}});
    assert_eq!(
        call(
            &app,
            "wrong",
            "POST",
            "/v1/ingest/adec",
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
        "/v1/ingest/adec",
        Some(bundle.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 2);
    let cursor_path = format!("/v1/ingest/adec/cursor?machineId=fixture&projectId={PROJECT}");
    let (_, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(state["cursor"], trailer["nextCursor"]);
    // A stale cursor is fenced.
    assert_eq!(
        call(&app, &token, "POST", "/v1/ingest/adec", Some(bundle))
            .await
            .0,
        StatusCode::CONFLICT
    );

    let (rows, next) = page(RESUME);
    let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,
        "cursor":{"expected":trailer["nextCursor"],"next":next["nextCursor"]}});
    let (status, counts) = call(&app, &token, "POST", "/v1/ingest/adec", Some(bundle)).await;
    assert_eq!(status, StatusCode::OK, "{counts}");
    assert_eq!(counts["uploaded"], 1);

    let decision = storage
        .adec_shadow("fixture", "11111111111111111111111111111111")
        .unwrap()
        .unwrap();
    assert_eq!(decision.pii, Some(true));
    assert_eq!(decision.kind.as_deref(), Some("decision"));
    assert_eq!(decision.subject_id.as_deref(), Some("review-needed"));
    assert_eq!(decision.choice.as_deref(), Some("yes"));
    assert_eq!(decision.margin.as_deref(), Some("0.4"));
    assert_eq!(decision.abstain, Some(false));
    assert_eq!(decision.outcome_label.as_deref(), Some("accepted"));
    let route = storage
        .adec_shadow("fixture", "22222222222222222222222222222222")
        .unwrap()
        .unwrap();
    // pii null is stored as unknown, never as public.
    assert_eq!(route.pii, None);
    assert_eq!(route.subject_id.as_deref(), Some("coding"));
    assert_eq!(route.choice.as_deref(), Some("fast"));
    assert_eq!(route.effort.as_deref(), Some("low"));
    assert_eq!(route.fallback_applied, Some(false));
    assert_eq!(route.project_id, PROJECT);
}

#[tokio::test]
async fn adec_ingest_refuses_text_unknown_keys_and_other_machines() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let (rows, _) = page(FIRST);
    let mut unknown = rows.clone();
    unknown[0]["state"] = json!("raw state text");
    let mut prose = rows.clone();
    prose[1]["policyId"] = json!("a policy written as a sentence");
    let mut bad_id = rows.clone();
    bad_id[0]["id"] = json!("not-a-shadow-id");
    for rows in [unknown, prose, bad_id] {
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows});
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/adec", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_adec_bundle");
    }
    let machine = crate::rotate_token(dir.path(), "machine-one", Some("machine-one"), None)
        .unwrap()
        .token
        .unwrap();
    let bundle = json!({"machineId":"machine-two","projectId":PROJECT,"rows":rows});
    let (status, body) = call(&app, &machine, "POST", "/v1/ingest/adec", Some(bundle)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "machine_forbidden");
}

#[tokio::test]
async fn adec_refuses_screened_envelope_before_writing() {
    for policy in [
        asrv_index::ScreenPolicy::new(&[], &[PROJECT]).unwrap(),
        asrv_index::ScreenPolicy::new(&[PROJECT], &[]).unwrap(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, storage) = app_with_policy(dir.path(), policy);
        let (rows, trailer) = page(FIRST);
        let bundle = json!({"machineId":"fixture","projectId":PROJECT,"rows":rows,"cursor":{"expected":null,"next":trailer["nextCursor"]}});
        let (status, reply) = call(&app, &token, "POST", "/v1/ingest/adec", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(reply["error"], "ingest_envelope_screened");
        assert!(!reply.to_string().contains(PROJECT));
        assert!(
            storage
                .adec_cursor("fixture", &crate::ingest::adec_source(PROJECT))
                .unwrap()
                .is_none()
        );
        assert!(
            storage
                .adec_shadow("fixture", "11111111111111111111111111111111")
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn adec_accepts_project_identifiers_with_path_like_suffixes() {
    for project in ["github.com/acme/credentials", "github.com/acme/demo.key"] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, _) = app_with_policy(dir.path(), asrv_index::ScreenPolicy::default());
        let (rows, trailer) = page(FIRST);
        let bundle = json!({"machineId":"fixture","projectId":project,"rows":rows,
            "cursor":{"expected":null,"next":trailer["nextCursor"]}});
        let (status, reply) = call(&app, &token, "POST", "/v1/ingest/adec", Some(bundle)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(reply["uploaded"], 2);
    }
}

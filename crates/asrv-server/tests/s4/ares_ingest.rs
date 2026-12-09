//! `POST /v1/ingest/ares` replaces a study with the snapshot streamed by agent-research v0.10.0.

use tower::ServiceExt;

use super::*;

const FULL: &str = include_str!("../../../asrv-cli/tests/fixtures/ares-v0.10.0-full.jsonl");
const SECOND: &str = include_str!("../../../asrv-cli/tests/fixtures/ares-v0.10.0-second.jsonl");
const STUDY: &str = "fd755a3f-7f3a-4617-bf88-4cef7affdec6";
const SOURCE: &str = "ares-dir:1111111111111111111111111111111111111111111111111111111111111111";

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
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorageBackend::open(dir).unwrap());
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

fn bundle(stream: &str, expected: Option<&str>) -> serde_json::Value {
    let (mut rows, trailer) = page(stream);
    for row in &mut rows {
        row.as_object_mut().unwrap().remove("question");
    }
    json!({"machineId":"fixture","studyId":STUDY,"source":SOURCE,"rows":rows,
        "cursor":{"expected":expected,"next":trailer["nextCursor"],"revision":i64::from(expected.is_some())}})
}

async fn claim_refs(app: &Router, token: &str, claim: &str) -> (StatusCode, Vec<String>) {
    let path = format!("/v1/lineage?ref=claim:{STUDY}:{claim}");
    let (status, graph) = call(app, token, "GET", &path, None).await;
    let refs = graph["nodes"].as_array().map_or_else(Vec::new, |nodes| {
        nodes
            .iter()
            .map(|node| {
                assert_eq!(node["scope"]["kind"], "study");
                assert_eq!(node["scope"]["id"], STUDY);
                node["ref"].as_str().unwrap().to_owned()
            })
            .collect()
    });
    (status, refs)
}

#[tokio::test]
async fn ares_snapshots_replace_rows_and_edges_and_fence_the_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, storage) = app(dir.path());
    let mut first = bundle(FULL, None);
    first["rows"].as_array_mut().unwrap().push(json!({
        "type": "edge",
        "from": "cache-helps",
        "to": "ev:field-notes",
        "kind": "claim-evidence",
        "schema": "agent-research.study-stream/v1",
        "private": false,
    }));
    assert_eq!(
        call(
            &app,
            "wrong",
            "POST",
            "/v1/ingest/ares",
            Some(first.clone())
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    let (status, report) = call(&app, &token, "POST", "/v1/ingest/ares", Some(first.clone())).await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(
        (&report["uploaded"], &report["removed"]),
        (&json!(5), &json!(0))
    );
    let next = first["cursor"]["next"].as_str().unwrap().to_owned();
    let cursor_path = format!("/v1/ingest/ares/cursor?machineId=fixture&source={SOURCE}");
    let (_, state) = call(&app, &token, "GET", &cursor_path, None).await;
    assert_eq!(state["cursor"], json!(next));
    assert_eq!(state["revision"], 1);
    for malformed_cursor in [
        "synthetic invalid cursor".to_owned(),
        format!("v1:01:{}", "a".repeat(64)),
        format!("v1:123456789:{}", "a".repeat(64)),
    ] {
        for field in ["expected", "next"] {
            let mut malformed = bundle(SECOND, Some(&next));
            malformed["cursor"][field] = json!(malformed_cursor);
            let (status, body) =
                call(&app, &token, "POST", "/v1/ingest/ares", Some(malformed)).await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(body["error"], "invalid_ares_cursor");
            assert!(!body.to_string().contains(&malformed_cursor));
        }
    }
    let mut foreign = bundle(SECOND, None);
    foreign["source"] = json!(format!("ares-dir:{}", "a".repeat(64)));
    let (status, body) = call(&app, &token, "POST", "/v1/ingest/ares", Some(foreign)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ares_ownership_conflict");
    let (status, refs) = claim_refs(&app, &token, "cache-helps").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(refs.len(), 3);
    assert!(refs.contains(&format!("claim:{STUDY}:cache-helps")));
    assert!(refs.iter().any(|r| r == "ref:ev:site-visit"), "{refs:?}");
    assert!(refs.iter().any(|r| r == "ev:field-notes"), "{refs:?}");
    let stored = storage.ares_rows(STUDY).unwrap();
    assert!(
        stored
            .iter()
            .all(|r| !r.row.contains("caching help") && !r.private)
    );

    // A stale cursor is refused.
    let (status, _) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ares",
        Some(bundle(SECOND, None)),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, refs) = claim_refs(&app, &token, "cache-helps").await;
    assert_eq!(status, StatusCode::OK);
    assert!(refs.iter().any(|r| r == "ref:ev:site-visit"), "{refs:?}");
    let (status, _) = claim_refs(&app, &token, "cache-costs").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The second snapshot drops cache-helps and its edge and links cache-costs instead.
    let (status, report) = call(
        &app,
        &token,
        "POST",
        "/v1/ingest/ares",
        Some(bundle(SECOND, Some(&next))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(
        (&report["deduped"], &report["removed"]),
        (&json!(2), &json!(3))
    );
    // Nodes persist, but the removed claim no longer reaches its reference.
    let (_, refs) = claim_refs(&app, &token, "cache-helps").await;
    assert!(!refs.iter().any(|r| r == "ref:ev:site-visit"), "{refs:?}");
    assert!(!refs.iter().any(|r| r == "ev:field-notes"), "{refs:?}");
    let (_, refs) = claim_refs(&app, &token, "cache-costs").await;
    assert_eq!(
        refs,
        [
            format!("claim:{STUDY}:cache-costs"),
            "ref:ev:site-visit".into()
        ]
    );
    assert_eq!(storage.ares_rows(STUDY).unwrap().len(), 3);
}

#[tokio::test]
async fn ares_ingest_refuses_text_bad_scopes_and_other_studies() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let mut question = bundle(FULL, None);
    question["rows"][0]["question"] = json!("Does caching help?");
    let mut claim_text = bundle(FULL, None);
    claim_text["rows"][1]["claim"] = json!("Caching reduces latency.");
    let mut no_study = bundle(FULL, None);
    no_study["rows"].as_array_mut().unwrap().remove(0);
    let mut foreign = bundle(FULL, None);
    foreign["studyId"] = json!("00000000-0000-4000-8000-000000000000");
    let mut bad_source = bundle(FULL, None);
    bad_source["source"] = json!("ares-dir:/home/someone/study");
    let mut bad_schema = bundle(FULL, None);
    bad_schema["rows"][1]["schema"] = json!("agent-research.study-stream/v2");
    for body in [
        question, claim_text, no_study, foreign, bad_source, bad_schema,
    ] {
        let (status, _) = call(&app, &token, "POST", "/v1/ingest/ares", Some(body)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
}

#[tokio::test]
async fn ares_ingest_refuses_invalid_claim_hashes_without_storing_the_bundle() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, storage) = app(dir.path());
    for hash in [
        "synthetic claim prose".to_owned(),
        "a".repeat(63),
        "A".repeat(64),
    ] {
        let mut input = bundle(FULL, None);
        let claim = input["rows"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|row| row["type"] == "claim")
            .unwrap();
        claim["claimSha256"] = json!(hash);
        let (status, body) = call(&app, &token, "POST", "/v1/ingest/ares", Some(input)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"], "invalid_ares_bundle");
        assert!(!body.to_string().contains(&hash));
        assert!(storage.ares_rows(STUDY).unwrap().is_empty());
        assert_eq!(storage.ares_cursor("fixture", SOURCE).unwrap(), None);
    }
}

#[tokio::test]
async fn ares_refuses_screened_envelope_before_writing() {
    for policy in [
        asrv_index::ScreenPolicy::new(&[], &[STUDY]).unwrap(),
        asrv_index::ScreenPolicy::new(&[STUDY], &[]).unwrap(),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let (app, token, storage) = app_with_policy(dir.path(), policy);
        let bundle = bundle(FULL, None);
        let (status, reply) = call(&app, &token, "POST", "/v1/ingest/ares", Some(bundle)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(reply["error"], "ingest_envelope_screened");
        assert!(!reply.to_string().contains(STUDY));
        assert!(storage.ares_cursor("fixture", SOURCE).unwrap().is_none());
        assert!(storage.ares_rows(STUDY).unwrap().is_empty());
    }
}

#[tokio::test]
async fn study_takeover_requires_owner_and_fences_the_previous_collector() {
    let dir = tempfile::tempdir().unwrap();
    let (app, owner, storage) = app(dir.path());
    let key = |machine| {
        crate::rotate_token(dir.path(), machine, Some(machine), None)
            .unwrap()
            .token
            .unwrap()
    };
    let former = key("fixture");
    let next = key("destination");
    let request = json!({"studyId": STUDY, "machineId": "destination"});
    let takeover = "/v1/studies/takeover";
    let ingest = "/v1/ingest/ares";

    assert_eq!(
        call(&app, &former, "POST", ingest, Some(bundle(FULL, None)))
            .await
            .0,
        StatusCode::OK
    );
    let (status, refusal) = call(&app, &former, "POST", takeover, Some(request.clone())).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(refusal["error"], "owner_required");
    assert!(storage.ares_cursor("fixture", SOURCE).unwrap().is_some());

    let (status, audit) = call(&app, &owner, "POST", takeover, Some(request)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(audit["previousMachineId"], "fixture");
    assert_eq!(audit["machineId"], "destination");
    assert!(audit["changedAt"].as_i64().unwrap() > 0);
    assert!(storage.ares_cursor("fixture", SOURCE).unwrap().is_none());
    assert_eq!(
        call(&app, &former, "POST", ingest, Some(bundle(FULL, None)))
            .await
            .0,
        StatusCode::CONFLICT
    );

    let query =
        format!("/v1/ingest/ares/cursor?machineId=destination&source={SOURCE}&studyId={STUDY}");
    assert_eq!(
        call(&app, &former, "GET", &query, None).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, pending) = call(&app, &next, "GET", &query, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pending, json!({"cursor": null, "revision": 2}));
    let mut replacement = bundle(SECOND, None);
    replacement["machineId"] = json!("destination");
    replacement["cursor"]["revision"] = pending["revision"].clone();
    assert_eq!(
        call(&app, &next, "POST", ingest, Some(replacement)).await.0,
        StatusCode::OK
    );
    assert_eq!(
        storage
            .ares_cursor("destination", SOURCE)
            .unwrap()
            .unwrap()
            .1,
        3
    );
    assert!(
        storage
            .ares_rows(STUDY)
            .unwrap()
            .iter()
            .all(|row| row.machine_id == "destination")
    );
}

use super::*;
use tower::ServiceExt;

#[tokio::test]
async fn capture_ingest_authenticates_and_queues_exactly_once() {
    let fixture =
        include_bytes!("../../../asrv-cli/tests/fixtures/agent-mem-v0.52.0-capture.jsonl");
    let (bundle, withheld) =
        crate::ingest::capture::parse_export(fixture, "example.test/team/repo", "1234567890abcdef")
            .unwrap();
    let bundle = bundle.unwrap();
    assert_eq!(withheld, 0);
    let dir = tempfile::tempdir().unwrap();
    let owner = crate::create_token(dir.path(), None)
        .unwrap()
        .token
        .unwrap();
    let other = crate::rotate_token(dir.path(), "other", Some("other"), None)
        .unwrap()
        .token
        .unwrap();
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let policy = Arc::new(RwLock::new(asrv_index::ScreenPolicy::default()));
    let app = router(AppState {
        data_dir: dir.path().to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::clone(&policy),
        storage: Arc::clone(&storage),
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    let send = |token: String, body: serde_json::Value| {
        app.clone().oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/v1/ingest/amem/capture")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
    };
    let payload = serde_json::to_value(&bundle).unwrap();
    assert_eq!(
        send(other, payload.clone()).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let mut invalid = payload.clone();
    invalid["rows"][0]["excerpt"] = "invalid digest".into();
    assert_eq!(
        send(owner.clone(), invalid).await.unwrap().status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(storage.stats().unwrap().jobs.queued, 0);
    for blocked in [
        asrv_index::ScreenPolicy::new(&[], &[&bundle.project]).unwrap(),
        asrv_index::ScreenPolicy::new(&[&bundle.project], &[]).unwrap(),
    ] {
        *policy.write().await = blocked;
        let response = send(owner.clone(), payload.clone()).await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let receipt: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(receipt["error"], "ingest_envelope_screened");
        assert!(!receipt.to_string().contains(&bundle.project));
        assert_eq!(storage.stats().unwrap().jobs.queued, 0);
    }
    *policy.write().await = asrv_index::ScreenPolicy::default();
    for expected in [2, 0] {
        let response = send(owner.clone(), payload.clone()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let receipt: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(receipt["uploaded"], expected);
    }
    assert_eq!(storage.stats().unwrap().jobs.queued, 1);

    for project in ["github.com/acme/credentials", "github.com/acme/demo.key"] {
        let mut payload = payload.clone();
        payload["project"] = json!(project);
        for row in payload["rows"].as_array_mut().unwrap() {
            row["project"] = json!(project);
            let mut authored = row.as_object().unwrap().clone();
            for key in ["schema", "type", "rowId", "contentHash"] {
                authored.remove(key);
            }
            let hash = crate::ingest::amem_hash(&authored, true);
            row["rowId"] = json!(hash);
            row["contentHash"] = json!(hash);
        }
        let response = send(owner.clone(), payload).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let receipt: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(receipt["uploaded"], 2);
    }
}

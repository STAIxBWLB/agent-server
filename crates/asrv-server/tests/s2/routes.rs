use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use tower::ServiceExt;

use super::*;
use asrv_storage::{EmbeddingNamespace, EmbeddingOutcome, EmbeddingResult, EmbeddingStage};

fn file_config(
    dir: &std::path::Path,
) -> Result<asrv_providers::EmbeddingConfig, asrv_providers::ProviderError> {
    Ok(serde_json::from_slice(&std::fs::read(dir.join("config.json")).unwrap()).unwrap())
}

async fn call(
    app: &Router,
    token: &str,
    route: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let request = axum::http::Request::builder()
        .uri(route)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let request = match body {
        Some(body) => request
            .method("POST")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => request.body(Body::empty()).unwrap(),
    };
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn ingest_auth_attribution_screening_cursors_and_delta() {
    let dir = tempfile::tempdir().unwrap();
    crate::create_token(dir.path(), None).unwrap();
    let token = crate::rotate_token(dir.path(), "fixture", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let config_path = dir.path().join("config.json");
    std::fs::write(&config_path, r#"{"denyPaths":["notes/restricted.md"]}"#).unwrap();
    let app = router(AppState {
        data_dir: dir.path().to_path_buf(),
        load_embedding_config: file_config,
        screen_policy: Arc::new(RwLock::new(
            crate::ingest::load_screen_policy(&config_path).unwrap(),
        )),
        storage: Arc::clone(&storage),

        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    let body = "A searchable note";
    let hash = format!("{:x}", Sha256::digest(body));
    let mut input = json!({"machineId":"fixture","vaultId":"example","streamRevision":1,
            "items":[{"stem":"note","body":body,"contentSha256":hash,"privacyTier":"standard"}]});
    assert_eq!(
        call(&app, "wrong", "/v1/ingest/vmem", Some(input.clone()))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    for field in ["machineId", "vaultId"] {
        let mut bad = input.clone();
        bad.as_object_mut().unwrap().remove(field);
        assert_eq!(
            call(&app, &token, "/v1/ingest/vmem", Some(bad)).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    let mut bad = input.clone();
    bad["items"][0]
        .as_object_mut()
        .unwrap()
        .remove("contentSha256");
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(bad)).await.0,
        StatusCode::BAD_REQUEST
    );
    let secret = "TOKEN = sample-value";
    input["items"]
        .as_array_mut()
        .unwrap()
        .push(json!({"stem":"blocked","body":secret,
            "contentSha256":format!("{:x}",Sha256::digest(secret)), "privacyTier":"standard"}));
    input["items"].as_array_mut().unwrap().push(json!({
        "stem":"restricted", "body":"A screened note",
        "contentSha256":format!("{:x}", Sha256::digest("A screened note")), "privacyTier":"standard"
    }));
    let (status, response) = call(&app, &token, "/v1/ingest/vmem", Some(input.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(response["uploaded"], 1);
    assert_eq!(response["droppedSecret"], 1);
    assert_eq!(response["droppedDenyPath"], 1);
    assert!(!response.to_string().contains(secret));
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(input)).await.1["uploaded"],
        0
    );
    let concurrent =
        json!({"machineId":"fixture","vaultId":"example","streamRevision":1,"items":[]});
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(concurrent))
            .await
            .0,
        StatusCode::CONFLICT
    );
    let (_, progress) = call(
        &app,
        &token,
        "/v1/ingest/cursors?machineId=fixture&vaultId=example",
        None,
    )
    .await;
    assert_eq!(progress["cursors"][0]["revision"], 1);
    assert_eq!(progress["hashes"]["note"], hash);
    assert!(progress["hashes"].get("blocked").is_none());
    assert!(progress["hashes"].get("restricted").is_none());

    let namespace = EmbeddingNamespace {
        model: "example-2",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let lease = storage
        .lease_next_job(100, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    assert_eq!(candidates.len(), 1);
    storage
        .finish_embedding_batch(
            &lease,
            &namespace,
            &[EmbeddingResult {
                item: &candidates[0],
                outcome: EmbeddingOutcome::Written {
                    values: &[1.0, 0.0],
                    upstream_model: "resolved-2",
                },
            }],
            101,
        )
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();
    let route = format!(
        "/v1/vmem/example/enrichment-delta?namespace={}",
        stage.namespace_id
    );
    let (_, delta) = call(&app, &token, &route, None).await;
    let entry = &delta["items"][0];
    assert_eq!(entry["expectedSha"], hash);
    assert_eq!(entry["dimensions"], 2);
    assert_eq!(
        entry["producer"],
        json!({"skill":"asrv-embedding","model":"resolved-2","version":"1"})
    );
    assert_eq!(entry["createdAt"], "1970-01-01T00:01:41.000Z");
    let bytes = STANDARD
        .decode(entry["vectorFloat32Base64"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        bytes,
        [1.0_f32.to_le_bytes(), 0.0_f32.to_le_bytes()].concat()
    );
    let cursor = delta["nextCursor"].as_i64().unwrap();
    assert_eq!(
        call(&app, &token, &format!("{route}&since={cursor}"), None)
            .await
            .1["items"],
        json!([])
    );

    let changed = "Changed searchable note";
    let expected = format!("{:x}", Sha256::digest(changed));
    let next = json!({"machineId":"fixture","vaultId":"example","streamRevision":2,
            "items":[{"stem":"note","body":changed,"contentSha256":expected,"privacyTier":"standard"}]});
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(next.clone()))
            .await
            .1["queuedEmbeddings"],
        1
    );
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(next)).await.1["queuedEmbeddings"],
        0
    );
    assert_eq!(call(&app, &token, &route, None).await.1["items"], json!([]));
    let queued = storage
        .lease_next_job(crate::unix_seconds().unwrap(), Duration::from_secs(30))
        .unwrap()
        .unwrap();
    assert_eq!(queued.id, lease.id);
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    assert_eq!(candidates[0].content_sha256, expected);

    let manifest = json!({"machineId":"fixture","vaultId":"example","streamRevision":3,"fullManifest":true,"items":[]});
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(manifest))
            .await
            .0,
        StatusCode::OK
    );
    let stale = json!({"machineId":"fixture","vaultId":"example","streamRevision":2,
        "items":[{"stem":"note","body":changed,"contentSha256":expected,"privacyTier":"standard"}]});
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(stale)).await,
        (StatusCode::CONFLICT, json!({"error":"revision_conflict"}))
    );
    let (_, found) = call(
        &app,
        &token,
        "/v1/search",
        Some(json!({"query":"searchable","mode":"lexical"})),
    )
    .await;
    assert_eq!(found["hits"], json!([]));
}

#[tokio::test]
async fn hybrid_search_degrades_on_503_and_timeout_and_provider_rejects_alias() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let behavior = Arc::new(AtomicU8::new(0));
    let server_behavior = Arc::clone(&behavior);
    let requests = Arc::new(AtomicUsize::new(0));
    let server_requests = Arc::clone(&requests);
    let provider_router = Router::new().route(
        "/v1/embeddings",
        post(move || {
            server_requests.fetch_add(1, Ordering::Relaxed);
            let behavior = server_behavior.load(Ordering::Relaxed);
            async move {
                let model = match behavior {
                    1 => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                    2 => {
                        sleep(Duration::from_secs(5)).await;
                        "resolved-2"
                    }
                    3 => "example:latest",
                    _ => "resolved-2",
                };
                Json(json!({"model":model,"data":[{"index":0,"embedding":[1.0,0.0]}]}))
                    .into_response()
            }
        }),
    );
    let task = tokio::spawn(async move { axum::serve(listener, provider_router).await.unwrap() });
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("config.json"),json!({"embeddingProviders":{"fixture":{
            "endpoint":format!("http://{address}/v1"),"model":"example-2","version":"1","dimensions":2,"onPrem":true
        }}}).to_string()).unwrap();
    crate::create_token(dir.path(), None).unwrap();
    let token = crate::rotate_token(dir.path(), "fixture", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let app = router(AppState {
        data_dir: dir.path().to_path_buf(),
        load_embedding_config: file_config,
        screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
        storage: Arc::clone(&storage),

        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    let body = "useful semantic search";
    let hash = format!("{:x}", Sha256::digest(body));
    let bundle = json!({"machineId":"fixture","vaultId":"example","streamRevision":1,
            "items":[{"stem":"note","body":body,"contentSha256":hash,"privacyTier":"standard"}]});
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(bundle)).await.0,
        StatusCode::OK
    );
    let provider = file_config(dir.path())
        .unwrap()
        .provider("fixture")
        .unwrap();
    let namespace = provider.namespace();
    let stage = EmbeddingStage::new("fixture".into(), &namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let lease = storage
        .lease_next_job(100, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    storage
        .finish_embedding_batch(
            &lease,
            &namespace,
            &[EmbeddingResult {
                item: &candidates[0],
                outcome: EmbeddingOutcome::Written {
                    values: &[1.0, 0.0],
                    upstream_model: "resolved-2",
                },
            }],
            101,
        )
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();

    let mut config: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("config.json")).unwrap()).unwrap();
    config["embeddingProviders"]["fixture"]["version"] = json!("2");
    std::fs::write(dir.path().join("config.json"), config.to_string()).unwrap();
    let query = json!({"query":"useful","scope":"vmem","mode":"hybrid"});
    let (status, mismatched) = call(&app, &token, "/v1/search", Some(query.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(mismatched["degraded"], "embedding_unavailable");
    assert_eq!(mismatched["hits"][0]["stem"], "note");
    assert!(mismatched["hits"][0]["scores"]["lexical"].is_number());
    assert!(mismatched["hits"][0]["scores"]["semantic"].is_null());
    assert_eq!(requests.load(Ordering::Relaxed), 0);
    config["embeddingProviders"]["fixture"]["version"] = json!("1");
    std::fs::write(dir.path().join("config.json"), config.to_string()).unwrap();

    for state in [0, 1, 2] {
        behavior.store(state, Ordering::Relaxed);
        let (status, response) = call(&app, &token, "/v1/search", Some(query.clone())).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(response["hits"][0]["stem"], "note");
        if state == 0 {
            assert_eq!(requests.load(Ordering::Relaxed), 1);
            assert!(response.get("degraded").is_none());
            assert!(response["hits"][0]["scores"]["semantic"].is_f64());
        } else {
            assert_eq!(response["degraded"], "embedding_unavailable");
            assert!(response["hits"][0]["scores"]["semantic"].is_null());
        }
    }
    behavior.store(3, Ordering::Relaxed);
    assert!(matches!(
        provider
            .embed(&[asrv_providers::EmbeddingInput {
                text: "query",
                privacy_tier: asrv_storage::PrivacyTier::Standard,
            }])
            .await,
        Err(asrv_providers::ProviderError::Response)
    ));
    task.abort();
    let _ = task.await;
}

#[test]
fn embedding_config_resolves_relative_key_file_from_data_directory() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config.json"),
        r#"{"embeddingProviders":{"fixture":{"endpoint":"http://127.0.0.1:1/v1","model":"example-2","version":"1","dimensions":2,"onPrem":true,"keyFile":"keys/provider.key"}}}"#,
    )
    .unwrap();
    let config = asrv_providers::EmbeddingConfig::load(dir.path()).unwrap();
    assert_eq!(
        config.embedding_providers["fixture"].key_file.as_deref(),
        Some(dir.path().join("keys/provider.key").as_path())
    );
}

#[tokio::test]
async fn amem_ingest_requires_authored_attribution_and_queues_each_entry_once() {
    let dir = tempfile::tempdir().unwrap();
    let token = crate::create_token(dir.path(), None)
        .unwrap()
        .token
        .unwrap();
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let app = router(AppState {
        data_dir: dir.path().to_path_buf(),
        load_embedding_config: file_config,
        screen_policy: Arc::new(RwLock::new(
            asrv_index::ScreenPolicy::new(&["restricted"], &[]).unwrap(),
        )),
        storage: Arc::clone(&storage),

        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    let vmem_token = crate::rotate_token(dir.path(), "vmem fixture", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    let seed = json!({"machineId":"fixture","vaultId":"example","streamRevision":1,
        "items":[{"stem":"seed","body":"seed","contentSha256":format!("{:x}", Sha256::digest("seed")),
            "privacyTier":"standard"}]});
    assert_eq!(
        call(&app, &vmem_token, "/v1/ingest/vmem", Some(seed))
            .await
            .0,
        StatusCode::OK
    );
    let namespace = EmbeddingNamespace {
        model: "example-2",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let lease = storage
        .lease_next_job(100, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    storage
        .finish_embedding_batch(
            &lease,
            &namespace,
            &[EmbeddingResult {
                item: &candidates[0],
                outcome: EmbeddingOutcome::Written {
                    values: &[1.0, 0.0],
                    upstream_model: "resolved-2",
                },
            }],
            101,
        )
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();

    // Generated with entryId and hashJSON from agent-mem v0.49.0 (ec602981).
    let mut row: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/amem-v0.49.0.jsonl")).unwrap();
    for field in ["entryId", "contentHash", "machineId"] {
        row.as_object_mut().unwrap().remove(field);
    }
    let expected_id = row.as_object_mut().unwrap().remove("id").unwrap();
    let wrap = |mut entry: serde_json::Value, hash: String| {
        let id = &hash[..32];
        entry["id"] = json!(id);
        json!({"entryId":id,"contentSha256":hash,"entry":entry,"privacyTier":"standard"})
    };
    let item = wrap(
        row.clone(),
        format!("{:x}", Sha256::digest(row.to_string())),
    );
    assert_eq!(item["entryId"], expected_id);
    let mut bundle = json!({"machineId":"0123456789aabbcc","projectId":"example.test/team/repo",
        "sessionId":"0123456789abcdef","items":[item]});
    let route = "/v1/ingest/amem";
    assert_eq!(
        call(&app, "wrong", route, Some(bundle.clone())).await.0,
        StatusCode::UNAUTHORIZED
    );
    for field in ["machineId", "projectId", "sessionId"] {
        let mut bad = bundle.clone();
        bad.as_object_mut().unwrap().remove(field);
        assert_eq!(
            call(&app, &token, route, Some(bad)).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    let mut bad = bundle.clone();
    bad["items"][0]
        .as_object_mut()
        .unwrap()
        .remove("contentSha256");
    assert_eq!(
        call(&app, &token, route, Some(bad)).await.0,
        StatusCode::BAD_REQUEST
    );
    for session in [serde_json::Value::Null, json!("fedcba9876543210")] {
        let mut bad = bundle.clone();
        if session.is_null() {
            bad["items"][0]["entry"]
                .as_object_mut()
                .unwrap()
                .remove("session");
        } else {
            bad["items"][0]["entry"]["session"] = session;
        }
        assert_eq!(
            call(&app, &token, route, Some(bad)).await,
            (
                StatusCode::BAD_REQUEST,
                json!({"error":"amem_attribution_mismatch"})
            )
        );
    }
    let mut bad = bundle.clone();
    bad["items"][0]["contentSha256"] = json!("a".repeat(64));
    assert_eq!(
        call(&app, &token, route, Some(bad)).await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error":"amem_hash_mismatch"})
        )
    );
    let mut bad = bundle.clone();
    bad["items"][0]["entry"]["tier"] = json!("unknown");
    assert_eq!(
        call(&app, &token, route, Some(bad)).await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error":"invalid_amem_entry"})
        )
    );
    let mut bad = bundle.clone();
    bad["items"] = json!(vec![item.clone(); crate::ingest::MAX_INGEST_ITEMS + 1]);
    assert_eq!(
        call(&app, &token, route, Some(bad)).await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error":"invalid_amem_bundle"})
        )
    );
    let mut bad = bundle.clone();
    bad["items"][0]["entry"]["text"] = json!("a".repeat(crate::ingest::MAX_INGEST_BYTES));
    assert_eq!(
        call(&app, &token, route, Some(bad)).await.0,
        StatusCode::PAYLOAD_TOO_LARGE
    );

    row["about"] = json!(["path:restricted"]);
    let hash = format!("{:x}", Sha256::digest(row.to_string()));
    bundle["items"]
        .as_array_mut()
        .unwrap()
        .push(wrap(row.clone(), hash));
    row["about"] = json!([]);
    let secret = "TOKEN = sample-value";
    row["text"] = json!(secret);
    let hash = format!("{:x}", Sha256::digest(row.to_string()));
    bundle["items"]
        .as_array_mut()
        .unwrap()
        .push(wrap(row, hash));
    let (status, first) = call(&app, &token, route, Some(bundle.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["uploaded"], 1);
    assert_eq!(first["queuedEmbeddings"], 1);
    assert_eq!(first["droppedDenyPath"], 1);
    assert_eq!(first["droppedSecret"], 1);
    assert!(!first.to_string().contains(secret));
    let (status, replay) = call(&app, &token, route, Some(bundle.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay["uploaded"], 0);
    assert_eq!(replay["deduped"], 1);
    assert_eq!(replay["queuedEmbeddings"], 0);
    assert!(!replay.to_string().contains(secret));
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].key.item_id, item["entryId"].as_str().unwrap());
    let (_, found) = call(
        &app,
        &token,
        "/v1/search",
        Some(json!({"query":"searchable","mode":"lexical","scope":"amem","projectId":"example.test/team/repo"})),
    )
    .await;
    assert_eq!(found["hits"].as_array().unwrap().len(), 1);
    assert_eq!(found["hits"][0]["entryId"], item["entryId"]);

    let now = crate::unix_seconds().unwrap();
    let lease = storage
        .lease_next_job(now, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    storage
        .finish_embedding_batch(
            &lease,
            &namespace,
            &[EmbeddingResult {
                item: &candidates[0],
                outcome: EmbeddingOutcome::Written {
                    values: &[0.0, 1.0],
                    upstream_model: "resolved-2",
                },
            }],
            now,
        )
        .unwrap();
    assert_eq!(
        storage
            .embedding_progress(&stage.namespace_id)
            .unwrap()
            .written,
        2
    );

    let amem_vectors = || {
        storage
            .vector_search(
                &namespace,
                &[0.0, 1.0],
                asrv_storage::SearchFilter {
                    scope: Some(asrv_storage::ItemScope::Amem),
                    project_id: Some("example.test/team/repo"),
                    vault_id: None,
                },
                5,
            )
            .unwrap()
    };
    assert_eq!(amem_vectors().len(), 1);

    bundle["items"] = json!([item]);
    bundle["items"][0]["privacyTier"] = json!("private");
    let (status, tightened) = call(&app, &token, route, Some(bundle.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(tightened["queuedEmbeddings"], 1);
    let progress = storage.embedding_progress(&stage.namespace_id).unwrap();
    assert_eq!(progress.written, 1);
    assert!(amem_vectors().is_empty());
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(
        candidates[0].privacy_tier,
        asrv_storage::PrivacyTier::Private
    );

    bundle["items"][0]["privacyTier"] = json!("pii");
    assert_eq!(
        call(&app, &token, route, Some(bundle.clone())).await.0,
        StatusCode::OK
    );
    bundle["items"][0]["privacyTier"] = json!("standard");
    assert_eq!(
        call(&app, &token, route, Some(bundle)).await,
        (StatusCode::CONFLICT, json!({"error":"entry_conflict"}))
    );
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].privacy_tier, asrv_storage::PrivacyTier::Pii);
}

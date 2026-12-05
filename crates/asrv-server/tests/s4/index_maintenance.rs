use std::sync::atomic::{AtomicUsize, Ordering};

use asrv_storage::{
    EmbeddingNamespace, EmbeddingOutcome, EmbeddingResult, EmbeddingStage, NewProposal,
    ProposalKind, ProposalProducer, ProposalSourceRef, ProposalTarget,
};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

use super::*;

async fn call(
    app: &Router,
    token: &str,
    method: &str,
    path: &str,
    body: serde_json::Value,
) -> (StatusCode, serde_json::Value) {
    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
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
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorageBackend::open(dir).unwrap());
    let app = router(AppState {
        data_dir: dir.to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
        storage: Arc::clone(&storage),

        access: None,
        started: Instant::now(),
    });
    (app, token, storage)
}

fn note(stem: &str, text: &str) -> serde_json::Value {
    json!({"stem":stem,"body":text,"contentSha256":format!("{:x}",Sha256::digest(text)),
           "privacyTier":"standard"})
}

fn bundle(revision: u64, items: Vec<serde_json::Value>) -> serde_json::Value {
    json!({"machineId":"fixture","vaultId":"vault","streamRevision":revision,"items":items})
}

#[tokio::test]
async fn deleted_notes_leave_search_vectors_proposals_and_provider_work() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, storage) = app(dir.path());
    let requests = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&requests);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let provider = Router::new().route(
        "/v1/embeddings",
        post(move || {
            count.fetch_add(1, Ordering::Relaxed);
            async {
                Json(json!({"model":"fixture-embed","data":[{"index":0,"embedding":[1.0,0.0]}]}))
            }
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, provider).await.unwrap() });
    std::fs::write(
        dir.path().join("config.json"),
        json!({"embeddingProviders":{"fixture":{
            "endpoint":endpoint,"model":"fixture-embed","version":"1","dimensions":2,"onPrem":true,
        }}})
        .to_string(),
    )
    .unwrap();

    let marked = note("marked", "purgeword indexed");
    let hash = marked["contentSha256"].as_str().unwrap();
    let upload = |revision, items| bundle(revision, items);
    assert_eq!(
        call(
            &app,
            &token,
            "POST",
            "/v1/ingest/vmem",
            upload(1, vec![marked.clone()])
        )
        .await
        .0,
        StatusCode::OK
    );
    storage
        .insert_proposal(&NewProposal {
            target: ProposalTarget::Vmem,
            scope: "vault".into(),
            kind: ProposalKind::Summary,
            producer: ProposalProducer {
                provider: "fixture".into(),
                model: "example-model".into(),
                version: "1".into(),
                prompt_sha256: "a".repeat(64),
                created_at: "2026-01-02T03:04:05Z".into(),
            },
            source_refs: vec![ProposalSourceRef {
                kind: ProposalTarget::Vmem,
                id: "marked".into(),
                sha256: hash.into(),
            }],
            expected_sha: Some(hash.into()),
            entry_id: None,
            payload: json!({"text":"purgeword proposal"}),
            uncertainty: None,
            competing_interpretations: Vec::new(),
        })
        .unwrap();
    let ns = EmbeddingNamespace {
        model: "fixture-embed",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &ns, true);
    let now = crate::unix_seconds().unwrap();
    storage.stage_embedding(&stage, now).unwrap();
    let lease = storage
        .lease_next_job(now, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    storage
        .finish_embedding_batch(
            &lease,
            &ns,
            &[EmbeddingResult {
                item: &candidates[0],
                outcome: EmbeddingOutcome::Written {
                    values: &[1.0, 0.0],
                    upstream_model: "fixture-embed",
                },
            }],
            now,
        )
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();
    let delta = format!(
        "/v1/vmem/vault/enrichment-delta?namespace={}",
        stage.namespace_id
    );
    assert_eq!(
        call(&app, &token, "GET", &delta, json!(null)).await.1["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    let pending = note("pending", "purgeword queued");
    assert_eq!(
        call(
            &app,
            &token,
            "POST",
            "/v1/ingest/vmem",
            upload(2, vec![pending.clone()])
        )
        .await
        .0,
        StatusCode::OK
    );
    let delete = "/v1/index/items";
    assert_eq!(
        call(
            &app,
            "wrong",
            "DELETE",
            delete,
            json!({"target":"vmem","scope":"vault"})
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(
            &app,
            &token,
            "DELETE",
            delete,
            json!({"target":"vmem","scope":"vault","itemId":"marked"})
        )
        .await,
        (StatusCode::OK, json!({"removed":1}))
    );
    assert_eq!(
        call(
            &app,
            &token,
            "DELETE",
            delete,
            json!({"target":"vmem","scope":"vault"})
        )
        .await,
        (StatusCode::OK, json!({"removed":1}))
    );

    let (_, search) = call(
        &app,
        &token,
        "POST",
        "/v1/search",
        json!({"query":"purgeword","mode":"lexical"}),
    )
    .await;
    assert_eq!(search["hits"], json!([]));
    assert_eq!(
        call(&app, &token, "GET", &delta, json!(null)).await.1["items"],
        json!([])
    );
    assert_eq!(
        call(
            &app,
            &token,
            "GET",
            "/v1/proposals?target=vmem&scope=vault&status=stale",
            json!(null)
        )
        .await
        .1["items"],
        json!([])
    );
    assert_eq!(
        call(
            &app,
            &token,
            "POST",
            "/v1/ingest/vmem",
            upload(3, vec![marked, pending])
        )
        .await
        .1["blockedPurged"],
        2
    );
    let now = crate::unix_seconds().unwrap();
    let lease = storage
        .lease_next_job(now, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    crate::embed_worker::run_embed_batch(storage, dir.path().to_owned(), lease)
        .await
        .unwrap();
    assert_eq!(requests.load(Ordering::Relaxed), 0);
    server.abort();
}

#[tokio::test]
async fn rescreen_reloads_policy_and_removes_disallowed_indexed_notes() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let action = "/v1/ingest/vmem";
    let blocked = note("blocked", "new-policy-marker");
    let first = bundle(1, vec![blocked.clone(), note("allowed", "ordinary")]);
    assert_eq!(
        call(&app, &token, "POST", action, first).await.1["uploaded"],
        2
    );
    std::fs::write(
        dir.path().join("config.json"),
        r#"{"piiPatterns":["new-policy-marker"]}"#,
    )
    .unwrap();
    assert_eq!(
        call(&app, &token, "POST", "/v1/index/rescreen", json!({})).await,
        (
            StatusCode::OK,
            json!({"removed":1,"droppedSecret":0,"droppedDenyPath":0,"droppedPii":1})
        )
    );
    assert_eq!(
        call(
            &app,
            &token,
            "POST",
            action,
            bundle(2, vec![blocked.clone()])
        )
        .await
        .1["droppedPii"],
        1
    );
    let (_, search) = call(
        &app,
        &token,
        "POST",
        "/v1/search",
        json!({"query":"ordinary","mode":"lexical"}),
    )
    .await;
    assert_eq!(search["hits"].as_array().unwrap().len(), 1);
    std::fs::write(dir.path().join("config.json"), "{}").unwrap();
    assert_eq!(
        call(&app, &token, "POST", "/v1/index/rescreen", json!({}))
            .await
            .1["removed"],
        0
    );
    let (_, reply) = call(&app, &token, "POST", action, bundle(3, vec![blocked])).await;
    assert_eq!(reply["uploaded"], 1);
    assert!(reply.get("blockedPurged").is_none());
}

#[tokio::test]
async fn machine_keys_have_scoped_reconciliation_and_live_revocation() {
    let dir = tempfile::tempdir().unwrap();
    let (app, owner, _) = app(dir.path());
    let key =
        crate::rotate_token(dir.path(), "fixture machine", Some("machine-one"), None).unwrap();
    let machine = key.token.as_deref().unwrap();
    let delete = json!({"target":"vmem","scope":"vault"});
    for (method, route, body) in [
        ("DELETE", "/v1/index/items", delete.clone()),
        ("POST", "/v1/index/rescreen", json!({})),
    ] {
        assert_eq!(
            call(&app, machine, method, route, body.clone()).await,
            (StatusCode::FORBIDDEN, json!({"error":"owner_required"}))
        );
        assert_eq!(
            call(&app, &owner, method, route, body).await.0,
            StatusCode::OK
        );
    }
    let begin = "/v1/ingest/amem/reconcile/begin";
    let finish = "/v1/ingest/amem/reconcile";
    let (status, reply) = call(
        &app,
        machine,
        "POST",
        begin,
        json!({"machineId":"machine-one","projectId":"fixture"}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        call(
            &app,
            machine,
            "POST",
            begin,
            json!({"machineId":"other-machine","projectId":"fixture"})
        )
        .await,
        (
            StatusCode::FORBIDDEN,
            json!({"error":"reconcile_machine_forbidden"})
        )
    );
    let mut manifest = json!({
        "machineId":"other-machine","projectId":"fixture","barrier":reply["barrier"],"entryIds":[],
    });
    assert_eq!(
        call(&app, machine, "POST", finish, manifest.clone()).await,
        (
            StatusCode::FORBIDDEN,
            json!({"error":"reconcile_machine_forbidden"})
        )
    );
    manifest["machineId"] = json!("machine-one");
    let entry_id = "a".repeat(32);
    let mut overlap = manifest.clone();
    overlap["entryIds"] = json!([entry_id]);
    overlap["screenedEntryIds"] = json!([entry_id]);
    assert_eq!(
        call(&app, machine, "POST", finish, overlap).await,
        (
            StatusCode::BAD_REQUEST,
            json!({"error":"invalid_amem_manifest"})
        )
    );

    assert_eq!(
        call(&app, machine, "POST", finish, manifest).await.0,
        StatusCode::OK
    );
    crate::revoke_token(dir.path(), &key.key_id).unwrap();
    assert_eq!(
        call(&app, machine, "GET", "/v1/status", json!(null))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&app, &owner, "GET", "/v1/status", json!(null)).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn machine_keys_cannot_ingest_observations_as_another_machine() {
    let data = tempfile::tempdir().unwrap();
    let (app, owner, storage) = app(data.path());
    let machine_id = "0123456789aabbcc";
    let other_id = "ffeeddccbbaa9988";
    let token = crate::rotate_token(data.path(), "fixture machine", Some(machine_id), None)
        .unwrap()
        .token
        .unwrap();
    let vmem = |id, stem| {
        let mut input = bundle(1, vec![note(stem, "fixture vault note")]);
        input["machineId"] = json!(id);
        input
    };
    let vmem_route = "/v1/ingest/vmem";
    // A refused bundle cannot take the write lock or reach any storage mutation.
    let denied = call(&app, &token, "POST", vmem_route, vmem(other_id, "other")).await;
    assert_eq!(denied.0, StatusCode::FORBIDDEN);
    assert_eq!(denied.1["error"], "machine_forbidden");
    assert!(storage.vmem_hashes("vault").unwrap().is_empty());
    assert_eq!(
        call(&app, &token, "POST", vmem_route, vmem(machine_id, "mine"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        call(&app, &owner, "POST", vmem_route, vmem(other_id, "other"))
            .await
            .0,
        StatusCode::OK
    );

    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/amem-v0.49.0.jsonl")).unwrap();
    let row = |id| {
        let mut entry = fixture.as_object().unwrap().clone();
        for extra in ["entryId", "machineId", "contentHash", "id"] {
            entry.remove(extra);
        }
        entry.insert("machine".into(), json!(id));
        let sha = crate::ingest::amem_hash(&entry, false);
        let entry_id = &sha[..32];
        entry.insert("id".into(), json!(entry_id));
        json!({"entryId":entry_id,"contentSha256":sha,
            "entry":entry,"privacyTier":"private"})
    };
    let amem = |id, items: Vec<serde_json::Value>| {
        json!({
            "machineId":id,"projectId":fixture["project"],"sessionId":fixture["session"],"items":items,
        })
    };
    let amem_route = "/v1/ingest/amem";
    for refused in [
        amem(other_id, vec![row(other_id)]),
        amem(machine_id, vec![row(machine_id), row(other_id)]),
    ] {
        let (status, response) = call(&app, &token, "POST", amem_route, refused).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(response["error"], "machine_forbidden");
    }
    let own = call(
        &app,
        &token,
        "POST",
        amem_route,
        amem(machine_id, vec![row(machine_id)]),
    )
    .await;
    assert_eq!(own.0, StatusCode::OK);
    assert_eq!(own.1["uploaded"], 1);
    assert_eq!(
        call(
            &app,
            &owner,
            "POST",
            amem_route,
            amem(other_id, vec![row(other_id)])
        )
        .await
        .0,
        StatusCode::OK
    );
}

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
    app_with_access(dir, None)
}

fn app_with_access(
    dir: &std::path::Path,
    access: Option<crate::access_jwt::AccessVerifier>,
) -> (Router, String, Arc<dyn StorageBackend>) {
    let token = crate::create_token(dir, None).unwrap().token.unwrap();
    let storage: Arc<dyn StorageBackend> = Arc::new(SqliteStorageBackend::open(dir).unwrap());
    let app = router(AppState {
        data_dir: dir.to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
        storage: Arc::clone(&storage),

        access: access.map(Arc::new),
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    (app, token, storage)
}

fn machine_token(dir: &std::path::Path, machine: &str) -> String {
    crate::rotate_token(dir, machine, Some(machine), None)
        .unwrap()
        .token
        .unwrap()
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
    let writer = machine_token(dir.path(), "fixture");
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
            &writer,
            "POST",
            "/v1/ingest/vmem",
            upload(1, vec![marked.clone()])
        )
        .await
        .0,
        StatusCode::OK
    );
    let proposal_id = storage
        .insert_proposal(&NewProposal {
            privacy_tier: None,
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
    let lineage_source = "/v1/lineage?ref=vault:vault:marked";
    let lineage_proposal = format!("/v1/lineage?ref=proposal:{proposal_id}");
    let (_, graph) = call(&app, &token, "GET", lineage_source, json!(null)).await;
    assert_eq!(graph["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(graph["edges"], json!([[1, 0]]));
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
            &writer,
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
        call(&app, &token, "GET", lineage_source, json!(null))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&app, &token, "GET", &lineage_proposal, json!(null))
            .await
            .0,
        StatusCode::NOT_FOUND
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
            &writer,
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
    let writer = machine_token(dir.path(), "fixture");
    let blocked = note("blocked", "new-policy-marker");
    let first = bundle(1, vec![blocked.clone(), note("allowed", "ordinary")]);
    assert_eq!(
        call(&app, &writer, "POST", action, first).await.1["uploaded"],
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
            &writer,
            "POST",
            action,
            bundle(2, vec![blocked.clone()])
        )
        .await
        .1["droppedPii"],
        1
    );
    assert_eq!(
        call(
            &app,
            &token,
            "GET",
            "/v1/lineage?ref=vault:vault:blocked",
            json!(null)
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &app,
            &token,
            "GET",
            "/v1/lineage?ref=vault:vault:allowed",
            json!(null)
        )
        .await
        .0,
        StatusCode::OK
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
    let (_, reply) = call(&app, &writer, "POST", action, bundle(3, vec![blocked])).await;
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
    let delete = json!({"target":"amem","scope":"fixture"});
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
    let admin = call(&app, &owner, "POST", vmem_route, vmem(other_id, "other")).await;
    assert_eq!(admin.0, StatusCode::FORBIDDEN);
    assert_eq!(admin.1["error"], "vault_machine_key_required");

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

#[tokio::test]
async fn lineage_graph_and_insight_group_fence() {
    use asrv_storage::{LineageEdge, LineageNode, LineageScope};

    let dir = tempfile::tempdir().unwrap();
    let (app, owner, storage) = app(dir.path());
    let machine = crate::rotate_token(dir.path(), "machine", Some("machine-one"), None)
        .unwrap()
        .token
        .unwrap();
    let project = "project:fixture";
    // The matching ID under a different scope kind must not open the vault.
    let vault = "vault:fixture";
    let study = "study:fixture";
    let node = |reference: &str, scope| LineageNode {
        reference: reference.into(),
        scope: LineageScope::parse(scope).unwrap(),
    };
    let nodes = [
        node("fixture/repo#5", project),
        node("task:fixture:4", project),
        node("review:fixture", project),
        node("mem:fixture", project),
        node("vault:fixture:note", vault),
        node("claim:fixture:result", study),
    ];
    let connect = |from: &LineageNode, to: &LineageNode| {
        storage
            .upsert_lineage_edge(&LineageEdge {
                from: from.clone(),
                to: to.clone(),
            })
            .unwrap();
    };
    // Reverse insertion order makes the route's ordering independent of row IDs.
    for pair in nodes.windows(2).rev() {
        connect(&pair[0], &pair[1]);
    }
    let root = "/v1/lineage?ref=task:fixture:4";
    let (status, isolated) = call(&app, &machine, "GET", root, json!(null)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(isolated["nodes"].as_array().unwrap().len(), 4);
    assert_eq!(isolated["boundary"], true);
    assert_eq!(isolated["truncated"], false);
    assert!(!isolated.to_string().contains("vault:fixture:note"));

    let extra = format!("{root}&scopes=%5B%22vault%3Afixture%22%2C%22study%3Afixture%22%5D");
    assert_eq!(
        call(&app, &machine, "GET", &extra, json!(null)).await.0,
        StatusCode::FORBIDDEN
    );
    let (status, expanded) = call(&app, &owner, "GET", &extra, json!(null)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(expanded["nodes"].as_array().unwrap().len(), 6);
    assert_eq!(expanded["edges"].as_array().unwrap().len(), 5);
    assert_eq!(expanded["boundary"], false);
    assert_eq!(expanded["truncated"], false);

    let config = dir.path().join("config.json");
    std::fs::write(
        &config,
        json!({"insightGroups":[[project,vault],[vault,study]]}).to_string(),
    )
    .unwrap();
    let transitive = call(&app, &machine, "GET", root, json!(null)).await.1;
    assert_eq!(transitive["nodes"].as_array().unwrap().len(), 5);
    assert_eq!(transitive["boundary"], true);
    std::fs::write(
        &config,
        json!({"insightGroups":[[project,vault,study]]}).to_string(),
    )
    .unwrap();
    assert_eq!(
        call(&app, &machine, "GET", root, json!(null)).await.1,
        expanded
    );

    // The issue is five hops from the claim. The middle-root query above includes
    // the entire chain without increasing the four-hop limit.
    let (_, depth) = call(
        &app,
        &owner,
        "GET",
        "/v1/lineage?ref=fixture/repo%235",
        json!(null),
    )
    .await;
    assert_eq!(depth["nodes"].as_array().unwrap().len(), 5);
    assert_eq!(depth["truncated"], true);
    connect(&nodes[2], &nodes[0]);
    let (_, cycle) = call(&app, &owner, "GET", root, json!(null)).await;
    assert_eq!(cycle["nodes"].as_array().unwrap().len(), 6);
    assert_eq!(cycle["edges"].as_array().unwrap().len(), 6);
    for i in (0..205).rev() {
        connect(&nodes[1], &node(&format!("review:fan-{i:03}"), project));
    }
    let (_, fan) = call(&app, &owner, "GET", root, json!(null)).await;
    assert_eq!(fan["nodes"].as_array().unwrap().len(), 200);
    assert_eq!(fan["truncated"], true);
    assert_eq!(call(&app, &owner, "GET", root, json!(null)).await.1, fan);
}

#[tokio::test]
async fn mcp_http_auth_and_tool_dispatch() {
    let dir = tempfile::tempdir().unwrap();
    let (app, token, _) = app(dir.path());
    let status =
        json!({"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"asrv_status"}});
    assert_eq!(
        call(&app, "wrong", "POST", "/v1/mcp", status.clone())
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let absent = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/v1/mcp")
                .body(Body::from(status.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(absent.status(), StatusCode::UNAUTHORIZED);
    for (name, value, code, error) in [
        (
            "origin",
            "https://example.test",
            StatusCode::FORBIDDEN,
            "mcp_origin_forbidden",
        ),
        (
            "mcp-protocol-version",
            "2024-11-05",
            StatusCode::BAD_REQUEST,
            "mcp_protocol_version_unsupported",
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/v1/mcp")
                    .header(header::AUTHORIZATION, format!("Bearer {token}"))
                    .header(name, value)
                    .body(Body::from(status.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), code);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["error"], error);
        for field in ["cause", "nextStep"] {
            assert!(body[field].as_str().is_some_and(|text| !text.is_empty()));
        }
    }
    let (code, init) = call(
        &app,
        &token,
        "POST",
        "/v1/mcp",
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-06-18","capabilities":{},
            "clientInfo":{"name":"fixture","version":"1"}
        }}),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(
        init["result"]["capabilities"]["tools"]["listChanged"],
        false
    );
    let stateless = |id: u64, method: &str, params: serde_json::Value| {
        let mut params = params;
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{}
        });
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
    };
    let post = |headers: Vec<(&'static str, String)>, body: serde_json::Value| {
        let app = app.clone();
        let token = token.clone();
        async move {
            let mut request = axum::http::Request::builder()
                .method("POST")
                .uri("/v1/mcp")
                .header(header::AUTHORIZATION, format!("Bearer {token}"));
            for (name, value) in headers {
                request = request.header(name, value);
            }
            let response = app
                .oneshot(request.body(Body::from(body.to_string())).unwrap())
                .await
                .unwrap();
            let code = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap();
            (
                code,
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(),
            )
        }
    };
    let headers = |method: &str, name: Option<&str>| {
        let mut list = vec![
            ("mcp-protocol-version", "2026-07-28".to_owned()),
            ("mcp-method", method.to_owned()),
        ];
        if let Some(name) = name {
            list.push(("mcp-name", name.to_owned()));
        }
        list
    };
    let (code, discover) = post(
        headers("server/discover", None),
        stateless(20, "server/discover", json!({})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(discover["result"]["resultType"], "complete");
    assert_eq!(
        discover["result"]["supportedVersions"],
        json!(["2026-07-28"])
    );
    assert_eq!(discover["result"]["cacheScope"], "private");
    let (code, list) = post(
        headers("tools/list", None),
        stateless(21, "tools/list", json!({})),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(list["result"]["tools"].as_array().unwrap().len(), 5);
    for name in ["asrv_status", "=?base64?YXNydl9zdGF0dXM=?="] {
        let (code, called) = post(
            headers("tools/call", Some(name)),
            stateless(
                22,
                "tools/call",
                json!({"name":"asrv_status","arguments":{}}),
            ),
        )
        .await;
        assert_eq!(code, StatusCode::OK);
        assert_eq!(called["result"]["resultType"], "complete");
        assert_eq!(called["result"]["isError"], false);
    }
    let mut old_version = stateless(23, "tools/list", json!({}));
    old_version["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] = json!("2025-06-18");
    let mut no_caps = stateless(24, "tools/list", json!({}));
    no_caps["params"]["_meta"]["io.modelcontextprotocol/clientCapabilities"] = json!("x");
    for (sent, body, expected_status, expected_code) in [
        (
            headers("tools/list", None),
            old_version,
            StatusCode::BAD_REQUEST,
            -32022,
        ),
        (
            headers("tools/list", None),
            no_caps,
            StatusCode::BAD_REQUEST,
            -32602,
        ),
        (
            vec![("mcp-method", "tools/list".to_owned())],
            stateless(25, "tools/list", json!({})),
            StatusCode::BAD_REQUEST,
            -32020,
        ),
        (
            headers("tools/call", None),
            stateless(26, "tools/list", json!({})),
            StatusCode::BAD_REQUEST,
            -32020,
        ),
        (
            headers("tools/call", Some("asrv_search")),
            stateless(
                27,
                "tools/call",
                json!({"name":"asrv_status","arguments":{}}),
            ),
            StatusCode::BAD_REQUEST,
            -32020,
        ),
        (
            headers("initialize", None),
            stateless(28, "initialize", json!({})),
            StatusCode::NOT_FOUND,
            -32601,
        ),
    ] {
        let (code, reply) = post(sent, body).await;
        assert_eq!(
            (code, reply["error"]["code"].as_i64()),
            (expected_status, Some(expected_code)),
            "{reply}"
        );
    }
    let (code, legacy) = call(
        &app,
        &token,
        "POST",
        "/v1/mcp",
        json!({"jsonrpc":"2.0","id":29,"method":"tools/list","params":{"_meta":{"progressToken":1}}}),
    )
    .await;
    assert_eq!(code, StatusCode::OK);
    assert!(legacy["result"].get("resultType").is_none());
    let (code, reply) = call(&app, &token, "POST", "/v1/mcp", status).await;
    assert_eq!(code, StatusCode::OK);
    assert_eq!(reply["id"], 7);
    assert_eq!(reply["result"]["isError"], false);
    let status: serde_json::Value =
        serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(status["jobs"]["deadLetter"], 0);
    let (_, missing) = call(
        &app,
        &token,
        "POST",
        "/v1/mcp",
        json!({"jsonrpc":"2.0","id":9,"method":"tools/call","params":{
            "name":"asrv_lineage","arguments":{"ref":"fixture/repo#99"}
        }}),
    )
    .await;
    assert_eq!(missing["result"]["isError"], true);
    assert_eq!(
        missing["result"]["structuredContent"],
        json!({
            "status":404,"error":"lineage_ref_missing","cause":"No indexed lineage node has that reference.",
            "nextStep":"Check the reference or push the source again."
        })
    );
    for args in [
        json!({"id":1,"status":"applied"}),
        json!({"id":1,"status":"pulled","reason":"fixture"}),
    ] {
        let (_, reply) = call(&app, &token, "POST", "/v1/mcp",
            json!({"jsonrpc":"2.0","id":8,"method":"tools/call","params":{"name":"asrv_proposal_ack","arguments":args}})
        ).await;
        assert_eq!(reply["error"]["code"], -32602);
    }
}

#[tokio::test]
async fn vault_takeover_requires_admin_and_changes_machine_delete_authority() {
    let dir = tempfile::tempdir().unwrap();
    let (app, owner, _) = app(dir.path());
    let first = machine_token(dir.path(), "fixture");
    let second = machine_token(dir.path(), "other");
    let write = "/v1/ingest/vmem";
    let takeover = "/v1/vaults/takeover";
    let delete = "/v1/index/items";
    let change = json!({"vaultId":"vault","machineId":"other"});
    let request = json!({"target":"vmem","scope":"vault","itemId":"note"});
    let created = call(
        &app,
        &first,
        "POST",
        write,
        bundle(1, vec![note("note", "fixture")]),
    )
    .await;
    assert_eq!(created.0, StatusCode::OK);
    assert_eq!(
        call(&app, &second, "POST", takeover, change.clone())
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    let denied = call(&app, &second, "DELETE", delete, request.clone()).await;
    assert_eq!(denied.0, StatusCode::FORBIDDEN);
    assert_eq!(denied.1["error"], "vault_machine_forbidden");
    let (status, audit) = call(&app, &owner, "POST", takeover, change).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(audit["previousMachineId"], "fixture");
    assert_eq!(audit["machineId"], "other");
    assert!(audit["changedAt"].as_i64().unwrap() > 0);
    assert_eq!(
        call(&app, &first, "DELETE", delete, request.clone())
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&app, &second, "DELETE", delete, request).await,
        (StatusCode::OK, json!({"removed":1}))
    );
}

#[tokio::test]
async fn access_service_identity_alone_cannot_administer_vaults() {
    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/access-subjects.json")).unwrap();
    let (verifier, jwks) = crate::access_jwt::tests::verifier_fixture(&fixture, None).await;
    let assertion = fixture["tokens"]["other_service"].as_str().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let (app, owner, _) = app_with_access(dir.path(), Some(verifier));
    let writer = machine_token(dir.path(), "fixture");
    let created = call(
        &app,
        &writer,
        "POST",
        "/v1/ingest/vmem",
        bundle(1, vec![note("note", "fixture")]),
    )
    .await;
    assert_eq!(created.0, StatusCode::OK);

    let request = |method, path, body: serde_json::Value, bearer: Option<&str>| {
        let mut builder = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header("cf-access-jwt-assertion", assertion);
        if let Some(bearer) = bearer {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {bearer}"));
        }
        app.clone()
            .oneshot(builder.body(Body::from(body.to_string())).unwrap())
    };
    let ordinary = request("GET", "/v1/status", json!(null), None)
        .await
        .unwrap();
    assert_eq!(ordinary.status(), StatusCode::OK);
    for (method, path, body) in [
        (
            "POST",
            "/v1/vaults/takeover",
            json!({"vaultId":"vault","machineId":"other"}),
        ),
        (
            "DELETE",
            "/v1/index/items",
            json!({"target":"vmem","scope":"vault","itemId":"note"}),
        ),
    ] {
        let denied = request(method, path, body.clone(), None).await.unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        let response = axum::body::to_bytes(denied.into_body(), 4096)
            .await
            .unwrap();
        let error: serde_json::Value = serde_json::from_slice(&response).unwrap();
        assert_eq!(error["error"], "owner_required");
        assert!(error["cause"].is_string());
        assert!(error["nextStep"].as_str().unwrap().contains("owner bearer"));

        let allowed = request(method, path, body, Some(&owner)).await.unwrap();
        assert_eq!(allowed.status(), StatusCode::OK);
    }
    jwks.abort();
}

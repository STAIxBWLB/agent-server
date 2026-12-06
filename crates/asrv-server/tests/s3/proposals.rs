use super::*;
use asrv_storage::{
    ItemKey, ItemScope, NewProposal, ProposalError, ProposalKind, ProposalProducer,
    ProposalSourceRef, ProposalTarget,
};
use sha2::{Digest, Sha256};
use tower::ServiceExt;

async fn call(
    app: &Router,
    token: &str,
    uri: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let request = axum::http::Request::builder()
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let request = match body {
        Some(body) => request
            .method("POST")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

fn vmem_proposal(hash: &str) -> NewProposal {
    NewProposal {
        privacy_tier: None,
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        kind: ProposalKind::Summary,
        producer: ProposalProducer {
            provider: "fixture".into(),
            model: "example-model".into(),
            version: "1".into(),
            prompt_sha256: "a".repeat(64),
            created_at: time::OffsetDateTime::now_utc()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap(),
        },
        source_refs: vec![ProposalSourceRef {
            kind: ProposalTarget::Vmem,
            id: "note".into(),
            sha256: hash.into(),
        }],
        expected_sha: Some(hash.into()),
        entry_id: None,
        payload: json!({"text":"proposalmarker searchable text"}),
        uncertainty: Some("One interpretation".into()),
        competing_interpretations: vec!["A second interpretation".into()],
    }
}

#[tokio::test]
async fn enrichment_proposals_page_and_ack_without_polluting_search() {
    let dir = tempfile::tempdir().unwrap();
    crate::create_token(dir.path(), None).unwrap();
    let token = crate::rotate_token(dir.path(), "fixture", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let app = router(AppState {
        data_dir: dir.path().to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
        storage: Arc::clone(&storage),

        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });
    let text = "Original searchable note";
    let hash = format!("{:x}", Sha256::digest(text));
    let snapshot = |revision, body: &str| {
        json!({
            "machineId":"fixture","vaultId":"vault","streamRevision":revision,
            "items":[{"stem":"note","body":body,"contentSha256":format!("{:x}",Sha256::digest(body)),
                      "privacyTier":"standard"}],
        })
    };
    assert_eq!(
        call(&app, &token, "/v1/ingest/vmem", Some(snapshot(1, text)))
            .await
            .0,
        StatusCode::OK
    );
    let draft = vmem_proposal(&hash);
    let mut whitespace = draft.clone();
    whitespace.scope = "different-vault".into();
    whitespace.source_refs[0].id = " ".into();
    assert!(storage.insert_proposal(&whitespace).is_ok());
    let mut invalid = draft.clone();
    invalid.producer.prompt_sha256.clear();
    let error = storage.insert_proposal(&invalid).unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&ProposalError::Invalid));
    let mut invalid = draft.clone();
    invalid.expected_sha = Some("b".repeat(64));
    assert!(storage.insert_proposal(&invalid).is_err());
    let mut invalid = draft.clone();
    invalid.source_refs.clear();
    assert!(storage.insert_proposal(&invalid).is_err());
    let mut invalid = draft.clone();
    invalid.payload = json!({"text":"x".repeat(asrv_storage::MAX_PROPOSAL_PAYLOAD_BYTES)});
    assert!(storage.insert_proposal(&invalid).is_err());

    let first = storage.insert_proposal(&draft).unwrap();
    let second = storage.insert_proposal(&draft).unwrap();
    let list = "/v1/proposals?target=vmem&scope=vault&status=pending&limit=1";
    let first_ack = format!("/v1/proposals/{first}/ack");
    let second_ack = format!("/v1/proposals/{second}/ack");
    assert_eq!(
        call(&app, "wrong", list, None).await.0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        call(&app, "wrong", &first_ack, Some(json!({"status":"applied"})))
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    let (status, page) = call(&app, &token, list, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["nextAfterId"], first);
    let proposal = &page["items"][0];
    assert_eq!(proposal["id"], first);
    assert_eq!(proposal["origin"], "model-derived");
    assert_eq!(proposal["status"], "pending");
    assert_eq!(proposal["target"], "vmem");
    assert_eq!(proposal["scope"], "vault");
    assert_eq!(
        proposal["producer"],
        serde_json::to_value(&draft.producer).unwrap()
    );
    assert_eq!(
        proposal["sourceRefs"],
        serde_json::to_value(&draft.source_refs).unwrap()
    );
    assert_eq!(proposal["expectedSha"], hash);
    assert_eq!(proposal["payload"], draft.payload);
    let (_, page) = call(&app, &token, &format!("{list}&afterId={first}"), None).await;
    assert_eq!(page["items"][0]["id"], second);
    assert!(page["nextAfterId"].is_null());
    assert_eq!(
        call(
            &app,
            &token,
            "/v1/proposals?target=vmem&scope=vault&limit=51",
            None
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    let search = |query| Some(json!({"query":query,"mode":"lexical","scope":"vmem"}));
    let (_, found) = call(&app, &token, "/v1/search", search("searchable")).await;
    assert_eq!(found["hits"].as_array().unwrap().len(), 1);
    assert_eq!(found["hits"][0]["origin"], "raw");
    assert_eq!(found["hits"][0]["stem"], "note");
    assert!(!found.to_string().contains("proposalmarker"));
    let (_, only_proposal) = call(&app, &token, "/v1/search", search("proposalmarker")).await;
    assert_eq!(only_proposal["hits"], json!([]));

    let pulled = json!({"status":"pulled","localReceiptId":"pull-1"});
    let (status, ack) = call(&app, &token, &first_ack, Some(pulled.clone())).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ack["localReceiptId"], "pull-1");
    assert_eq!(ack["status"], "pulled");
    assert_eq!(
        call(&app, &token, &first_ack, Some(pulled)).await.0,
        StatusCode::OK
    );
    let applied = json!({"status":"applied","localReceiptId":"apply-1"});
    assert_eq!(
        call(&app, &token, &first_ack, Some(applied.clone()))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        call(&app, &token, &first_ack, Some(applied)).await.0,
        StatusCode::OK
    );
    for unexpected in ["pulled", "rejected", "stale"] {
        assert_eq!(
            call(&app, &token, &first_ack, Some(json!({"status":unexpected}))).await,
            (
                StatusCode::CONFLICT,
                json!({"error":"proposal_state_conflict"})
            )
        );
    }
    assert_eq!(
        call(&app, &token, &first_ack, Some(json!({"status":"pending"})))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        call(
            &app,
            &token,
            "/v1/proposals/900/ack",
            Some(json!({"status":"pulled"}))
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );

    assert_eq!(
        call(
            &app,
            &token,
            "/v1/ingest/vmem",
            Some(snapshot(2, "Changed note"))
        )
        .await
        .0,
        StatusCode::OK
    );
    assert_eq!(call(&app, &token, list, None).await.1["items"], json!([]));
    let stale_list = "/v1/proposals?target=vmem&scope=vault&status=stale";
    let (_, stale) = call(&app, &token, stale_list, None).await;
    assert_eq!(stale["items"][0]["id"], second);
    assert_eq!(stale["items"][0]["status"], "stale");
    assert_eq!(
        call(&app, &token, &second_ack, Some(json!({"status":"applied"}))).await,
        (StatusCode::CONFLICT, json!({"error":"proposal_stale"}))
    );
    assert_eq!(
        call(
            &app,
            &token,
            "/v1/proposals/stale-all/ack",
            Some(json!({"target":"vmem","scope":"vault"}))
        )
        .await,
        (StatusCode::OK, json!({"acknowledged":1}))
    );
    let (_, pending) = call(&app, &token, list, None).await;
    assert_eq!(pending["items"], json!([]));
}

#[test]
fn amem_proposal_binds_exact_entry_and_project() {
    let dir = tempfile::tempdir().unwrap();
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    let id = "a".repeat(32);
    let hash = "a".repeat(64);
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "host.example/team/repo".into(),
        item_id: id.clone(),
    };
    storage
        .upsert_items(&[asrv_storage::IndexItem {
            key: &key,
            machine_id: "fixture",
            session_id: Some("session"),
            content_sha256: &hash,
            body: "Existing note",
            privacy_tier: asrv_storage::PrivacyTier::Private,
        }])
        .unwrap();
    let mut draft = vmem_proposal(&hash);
    draft.target = ProposalTarget::Amem;
    draft.scope = key.scope_id.clone();
    draft.kind = ProposalKind::Finding;
    draft.entry_id = Some(id.clone());
    draft.expected_sha = None;
    draft.source_refs[0].kind = ProposalTarget::Amem;
    draft.source_refs[0].id = id;
    let proposal_id = storage.insert_proposal(&draft).unwrap();
    let query = asrv_storage::ProposalQuery {
        target: ProposalTarget::Amem,
        scope: draft.scope.clone(),
        status: asrv_storage::ProposalStatus::Pending,
        after_id: 0,
        limit: 5,
    };
    let page = storage.list_proposals(&query).unwrap();
    assert_eq!(page.items[0].id, proposal_id);
    assert_eq!(page.items[0].status, asrv_storage::ProposalStatus::Pending);
    draft.entry_id = Some("b".repeat(32));
    assert!(storage.insert_proposal(&draft).is_err());
    draft.entry_id = Some(draft.source_refs[0].id.clone());
    draft.scope = "other".into();
    let wrong_scope = storage.insert_proposal(&draft).unwrap();
    let error = storage
        .ack_proposal(
            wrong_scope,
            &asrv_storage::ProposalAck {
                status: asrv_storage::ProposalStatus::Applied,
                local_receipt_id: None,
            },
        )
        .unwrap_err();
    assert_eq!(error.downcast_ref(), Some(&ProposalError::Stale));
}

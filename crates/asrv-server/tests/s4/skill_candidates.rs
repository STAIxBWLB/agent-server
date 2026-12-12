use super::*;
use asrv_storage::{
    AmemNote, IndexItem, ItemKey, ItemScope, LineageScope, NewSkillCandidate, NewSkillCandidateJob,
    PrivacyTier, SkillCandidateKind, SkillCandidateProducer, SkillCandidateSource,
    SkillCandidateSourceKind, SkillCandidateStatus, StorageBackend, skill_candidate_group_sha256,
};
use tower::ServiceExt;

fn seed_candidate(storage: &dyn StorageBackend) -> String {
    let project = "project";
    let keys = (0..3)
        .map(|index| ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: format!("entry-{index}"),
        })
        .collect::<Vec<_>>();
    let hashes = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
    let tasks = ["task-a", "task-b", "task-b"];
    let items = (0..3)
        .map(|index| IndexItem {
            key: &keys[index],
            machine_id: "fixture",
            session_id: Some("session"),
            content_sha256: &hashes[index],
            body: "failure evidence",
            privacy_tier: PrivacyTier::Private,
        })
        .collect::<Vec<_>>();
    let notes = tasks
        .iter()
        .map(|task| AmemNote {
            authored_at: "2026-12-01T00:00:00Z",
            kind: Some("fail"),
            task: Some(task),
        })
        .collect::<Vec<_>>();
    storage.ingest_amem_notes(&items, &notes, 100).unwrap();

    let scopes = vec![LineageScope::parse("project:project").unwrap()];
    let group_sha256 = skill_candidate_group_sha256(&scopes);
    let recipe = "d".repeat(64);
    let job = NewSkillCandidateJob {
        dedupe_key: "route-skill-candidate".into(),
        group_scopes: scopes.clone(),
        group_sha256: group_sha256.clone(),
        seed_ref: "mem:entry-0".into(),
        cluster_sha256: "c".repeat(64),
        recipe: recipe.clone(),
    };
    storage
        .queue_skill_candidate_job(&job, 100)
        .unwrap()
        .unwrap();
    let lease = storage
        .lease_enrichment_job(100, Duration::from_secs(30), true, true, true, true)
        .unwrap()
        .unwrap();
    assert_eq!(lease.kind, asrv_storage::SKILL_MINER);
    let candidate = NewSkillCandidate {
        group_scopes: scopes,
        group_sha256,
        seed_ref: "mem:entry-0".into(),
        recipe,
        kind: SkillCandidateKind::Skill,
        draft: "Observed 2026-12-01; recheck after the next review.".into(),
        sources: (0..3)
            .map(|index| SkillCandidateSource {
                kind: SkillCandidateSourceKind::Amem,
                reference: format!("mem:entry-{index}"),
                finding_id: None,
                project: project.into(),
                content_sha256: hashes[index].clone(),
                episode_id: format!("project:entry-{index}"),
                task: Some(tasks[index].into()),
                pr: None,
            })
            .collect(),
        privacy_tier: PrivacyTier::Private,
        producer: SkillCandidateProducer {
            provider: "fixture".into(),
            model: "fixture-model".into(),
            version: "1".into(),
            prompt_sha256: "e".repeat(64),
            created_at: 101,
        },
    };
    assert_eq!(
        storage
            .finish_skill_candidate_job(&lease, Some(&candidate), 101)
            .unwrap(),
        asrv_storage::JobFinish::Completed
    );
    storage.list_skill_candidates(10).unwrap()[0].id.clone()
}

#[tokio::test]
async fn skill_candidate_routes_are_owner_only_and_record_only_the_decision() {
    let dir = tempfile::tempdir().unwrap();
    let owner = crate::create_token(dir.path(), None)
        .unwrap()
        .token
        .unwrap();
    let machine = crate::rotate_token(dir.path(), "fixture", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    let backend = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let candidate_id = seed_candidate(backend.as_ref());
    let storage: Arc<dyn StorageBackend> = backend.clone();
    let app = router(AppState {
        data_dir: dir.path().to_owned(),
        load_embedding_config: asrv_providers::EmbeddingConfig::load,
        screen_policy: Arc::new(RwLock::new(asrv_index::ScreenPolicy::default())),
        storage,
        access: None,
        started: Instant::now(),
        hygiene_status: Default::default(),
        storage_driver: Default::default(),
    });

    for (method, uri, body) in [
        ("GET", "/v1/insights/skill-candidates", None),
        (
            "POST",
            "/v1/insights/skill-candidates/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            Some(json!({"status":"accepted"})),
        ),
    ] {
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {machine}"));
        if body.is_some() {
            request = request.header(header::CONTENT_TYPE, "application/json");
        }
        let request = request
            .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    let decision = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/v1/insights/skill-candidates/{candidate_id}"))
        .header(header::AUTHORIZATION, format!("Bearer {owner}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(json!({"status":"accepted"}).to_string()))
        .unwrap();
    let response = app.clone().oneshot(decision).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
        .await
        .unwrap();
    let candidate: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(candidate["status"], "accepted");
    assert_eq!(candidate["origin"], "model-derived");
    assert_eq!(
        backend.list_skill_candidates(10).unwrap()[0].status,
        SkillCandidateStatus::Accepted
    );
}

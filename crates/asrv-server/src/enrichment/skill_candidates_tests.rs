use std::sync::{Arc, Mutex};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use asrv_providers::ProviderError;
use asrv_storage::{
    AmemNote, EmbeddingOutcome, EmbeddingResult, EmbeddingStage, IndexItem, ItemKey, ItemScope,
    JobLease, SkillCandidateStatus, SqliteStorageBackend, StorageBackend,
};
use axum::{Json, Router, extract::State, routing::post};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

use super::*;

async fn fake_llm_server(
    outside_ref: bool,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    async fn complete(
        State((requests, outside_ref)): State<(Arc<Mutex<Vec<Value>>>, bool)>,
        Json(request): Json<Value>,
    ) -> Json<Value> {
        let frame = request["messages"][1]["content"].as_str().unwrap();
        let values: Vec<Value> = serde_json::from_str(frame.lines().nth(1).unwrap()).unwrap();
        let refs = if outside_ref {
            vec!["not-in-this-cluster".to_owned()]
        } else {
            values
                .iter()
                .take(3)
                .map(|value| value["id"].as_str().unwrap().to_owned())
                .collect()
        };
        requests.lock().unwrap().push(request);
        Json(json!({
            "model":"served-model",
            "choices":[{
                "finish_reason":"stop",
                "message":{"content":serde_json::to_string(&json!({
                    "items":[{
                        "artifact":{
                            "kind":"skill",
                            "text":"Retry the indexed write using the stored key.",
                            "observedDate":"2026-12-12",
                            "recheckCondition":"Review the next repeated write failure."
                        },
                        "sourceRefs":refs
                    }]
                })).unwrap()}
            }],
            "usage":{"prompt_tokens":11,"completion_tokens":7}
        }))
    }

    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/v1/chat/completions", post(complete))
        .with_state((Arc::clone(&requests), outside_ref));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (endpoint, requests, server)
}

fn write_config(dir: &TempDir, endpoint: &str, llm_on_prem: bool) {
    std::fs::write(
        dir.path().join("config.json"),
        serde_json::to_vec(&json!({
            "insightGroups":[["project:project"]],
            "skillMinerSimilarityThreshold":0.90,
            "embeddingProviders":{"fixture-embed":{
                "endpoint":"http://127.0.0.1:1/v1",
                "model":"fixture-embed",
                "version":"1",
                "dimensions":2,
                "onPrem":true
            }},
            "activeSkillMiner":"fixture-llm",
            "llmProviders":{"fixture-llm":{
                "endpoint":endpoint,
                "model":"fixture-model",
                "version":"1",
                "onPrem":llm_on_prem,
                "allowGatewayFallback":if llm_on_prem {Some(false)} else {None},
                "acceptedResponseModels":["served-model"]
            }}
        }))
        .unwrap(),
    )
    .unwrap();
}

fn seed_cluster(storage: &dyn StorageBackend, tier: PrivacyTier, tasks: [&str; 3]) {
    let keys = (0..3)
        .map(|index| ItemKey {
            scope: ItemScope::Amem,
            scope_id: "project".into(),
            item_id: format!("entry-{index}"),
        })
        .collect::<Vec<_>>();
    let hashes = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
    let items = (0..3)
        .map(|index| IndexItem {
            key: &keys[index],
            machine_id: "fixture",
            session_id: Some("session"),
            content_sha256: &hashes[index],
            body: "a repeated local failure",
            privacy_tier: tier,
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

    let namespace = EmbeddingNamespace {
        model: "fixture-embed",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture-embed".into(), &namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let lease = storage
        .lease_next_job(100, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    let vector = [1.0_f32, 0.0];
    let results = candidates
        .iter()
        .map(|item| EmbeddingResult {
            item,
            outcome: EmbeddingOutcome::Written {
                values: &vector,
                upstream_model: "fixture-embed",
            },
        })
        .collect::<Vec<_>>();
    storage
        .finish_embedding_batch(&lease, &namespace, &results, 100)
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();
}

fn worker(dir: &TempDir) -> SkillCandidateMiner {
    SkillCandidateMiner::load(dir.path()).unwrap().unwrap()
}

fn lease_candidate_job(storage: &dyn StorageBackend) -> JobLease {
    storage
        .lease_enrichment_job(
            crate::unix_seconds().unwrap(),
            Duration::from_secs(60),
            true,
            true,
            true,
            true,
        )
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn private_cluster_never_reaches_an_off_prem_skill_provider() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false).await;
    write_config(&dir, &endpoint, false);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster(
        storage.as_ref(),
        PrivacyTier::Private,
        ["task-a", "task-b", "task-b"],
    );
    let miner = worker(&dir);

    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        1
    );
    let lease = lease_candidate_job(storage.as_ref());
    miner
        .run(&storage, dir.path().to_owned(), lease)
        .await
        .unwrap();

    assert!(requests.lock().unwrap().is_empty());
    assert!(storage.list_skill_candidates(10).unwrap().is_empty());
    server.abort();
}

#[tokio::test]
async fn same_cluster_recipe_is_drafted_once_and_saved_with_exact_citations() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false).await;
    write_config(&dir, &endpoint, false);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster(
        storage.as_ref(),
        PrivacyTier::Standard,
        ["task-a", "task-b", "task-b"],
    );
    let miner = worker(&dir);

    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        1
    );
    let lease = lease_candidate_job(storage.as_ref());
    miner
        .run(&storage, dir.path().to_owned(), lease)
        .await
        .unwrap();
    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        0
    );

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].status, SkillCandidateStatus::Pending);
    assert_eq!(candidates[0].sources.len(), 3);
    assert!(candidates[0].draft.contains("Incident refs: mem:entry-0"));
    server.abort();
}

#[tokio::test]
async fn unsupported_cluster_and_outside_citation_do_not_create_candidates() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(true).await;
    write_config(&dir, &endpoint, false);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster(
        storage.as_ref(),
        PrivacyTier::Standard,
        ["same-task", "same-task", "same-task"],
    );
    let miner = worker(&dir);
    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        0
    );
    assert!(requests.lock().unwrap().is_empty());
    assert!(storage.list_skill_candidates(10).unwrap().is_empty());
    server.abort();

    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(true).await;
    write_config(&dir, &endpoint, false);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster(
        storage.as_ref(),
        PrivacyTier::Standard,
        ["task-a", "task-b", "task-b"],
    );
    let miner = worker(&dir);
    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        1
    );
    let lease = lease_candidate_job(storage.as_ref());
    let result = miner.run(&storage, dir.path().to_owned(), lease).await;
    assert!(matches!(
        result,
        Err(EnrichmentError::Provider(ProviderError::Response))
    ));
    assert_eq!(requests.lock().unwrap().len(), 1);
    assert!(storage.list_skill_candidates(10).unwrap().is_empty());
    server.abort();
}

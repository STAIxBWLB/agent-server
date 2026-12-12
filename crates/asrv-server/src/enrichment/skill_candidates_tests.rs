use std::sync::{Arc, Mutex};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use asrv_providers::ProviderError;
use asrv_storage::{
    AmemNote, EmbeddingOutcome, EmbeddingResult, EmbeddingStage, IndexItem, ItemKey, ItemScope,
    JobErrorClass, JobLease, SkillCandidateStatus, SqliteStorageBackend, StorageBackend,
};
use axum::{
    Json, Router,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;

use super::*;

#[derive(Clone)]
struct FakeLlmState {
    requests: Arc<Mutex<Vec<Value>>>,
    outside_ref: bool,
    fail_on_request: Option<usize>,
}

async fn fake_llm_server(
    outside_ref: bool,
    fail_on_request: Option<usize>,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    async fn complete(State(state): State<FakeLlmState>, Json(request): Json<Value>) -> Response {
        let request_number = {
            let mut requests = state.requests.lock().unwrap();
            requests.push(request.clone());
            requests.len()
        };
        if state.fail_on_request == Some(request_number) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error":"fixture failure"})),
            )
                .into_response();
        }
        let frame = request["messages"][1]["content"].as_str().unwrap();
        let values: Vec<Value> = serde_json::from_str(frame.lines().nth(1).unwrap()).unwrap();
        let refs = if state.outside_ref {
            vec!["not-in-this-cluster".to_owned()]
        } else {
            values
                .iter()
                .take(3)
                .map(|value| value["id"].as_str().unwrap().to_owned())
                .collect()
        };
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
        .into_response()
    }

    let requests = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/v1/chat/completions", post(complete))
        .with_state(FakeLlmState {
            requests: Arc::clone(&requests),
            outside_ref,
            fail_on_request,
        });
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
    seed_cluster_entries_for_project(storage, "project", tier, tasks);
    embed_seeded_entries(storage);
}

fn seed_cluster_entries_for_project(
    storage: &dyn StorageBackend,
    project: &str,
    tier: PrivacyTier,
    tasks: [&str; 3],
) {
    seed_cluster_entries_with_tiers_for_project(storage, project, [tier; 3], tasks);
}

fn seed_cluster_with_tiers(
    storage: &dyn StorageBackend,
    tiers: [PrivacyTier; 3],
    tasks: [&str; 3],
) {
    seed_cluster_entries_with_tiers_for_project(storage, "project", tiers, tasks);
    embed_seeded_entries(storage);
}

fn seed_cluster_entries_with_tiers_for_project(
    storage: &dyn StorageBackend,
    project: &str,
    tiers: [PrivacyTier; 3],
    tasks: [&str; 3],
) {
    let keys = (0..3)
        .map(|index| ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: format!("{project}-entry-{index}"),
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
            privacy_tier: tiers[index],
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
}

fn embed_seeded_entries(storage: &dyn StorageBackend) {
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
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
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
async fn pii_member_fences_the_whole_cluster_and_sets_candidate_privacy() {
    let tiers = [
        PrivacyTier::Standard,
        PrivacyTier::Standard,
        PrivacyTier::Pii,
    ];
    let tasks = ["task-a", "task-b", "task-b"];

    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
    write_config(&dir, &endpoint, false);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster_with_tiers(storage.as_ref(), tiers, tasks);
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

    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster_with_tiers(storage.as_ref(), tiers, tasks);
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
    assert_eq!(requests.lock().unwrap().len(), 1);
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].privacy_tier, "pii");
    assert_eq!(candidates[0].sources.len(), 3);
    server.abort();
}

#[tokio::test]
async fn same_cluster_recipe_is_drafted_once_and_saved_with_exact_citations() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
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
    assert!(
        candidates[0]
            .draft
            .contains("Incident refs: mem:project-entry-0")
    );
    server.abort();
}

#[tokio::test]
async fn unsupported_cluster_and_outside_citation_do_not_create_candidates() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(true, None).await;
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
    let (endpoint, requests, server) = fake_llm_server(true, None).await;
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

#[tokio::test]
async fn unconfigured_skill_miner_makes_no_llm_requests() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
    write_config(&dir, &endpoint, true);
    let config_path = dir.path().join("config.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    config.as_object_mut().unwrap().remove("activeSkillMiner");
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster(
        storage.as_ref(),
        PrivacyTier::Standard,
        ["task-a", "task-b", "task-b"],
    );

    assert!(SkillCandidateMiner::load(dir.path()).unwrap().is_none());
    assert!(requests.lock().unwrap().is_empty());
    server.abort();
}

fn request_input_texts(request: &Value) -> Vec<String> {
    let frame = request["messages"][1]["content"].as_str().unwrap();
    let values: Vec<Value> = serde_json::from_str(frame.lines().nth(1).unwrap()).unwrap();
    values
        .iter()
        .map(|value| value["text"].as_str().unwrap().to_owned())
        .collect()
}

fn seed_large_cluster(storage: &dyn StorageBackend) {
    let project = "project";
    let body = format!("large failure evidence {}", "x".repeat(40_000));
    let tasks = ["task-a", "task-b", "task-b", "task-b"];
    let hashes = [
        "a".repeat(64),
        "b".repeat(64),
        "c".repeat(64),
        "d".repeat(64),
    ];
    let keys = (0..tasks.len())
        .map(|index| ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: format!("large-entry-{index}"),
        })
        .collect::<Vec<_>>();
    let items = (0..tasks.len())
        .map(|index| IndexItem {
            key: &keys[index],
            machine_id: "fixture",
            session_id: Some("session"),
            content_sha256: &hashes[index],
            body: &body,
            privacy_tier: PrivacyTier::Standard,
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
    embed_seeded_entries(storage);
}

#[tokio::test]
async fn large_cluster_uses_the_provider_text_budget_without_failing_its_job() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_large_cluster(storage.as_ref());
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

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let input_texts = request_input_texts(&requests[0]);
    assert_eq!(input_texts.len(), 3);
    assert!(
        input_texts.iter().map(String::len).sum::<usize>()
            <= asrv_providers::MAX_LLM_INPUT_TEXT_BYTES
    );
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].sources.len(), 3);
    server.abort();
}

#[tokio::test]
async fn completed_candidate_survives_later_llm_failure_and_retry_requests_only_unfinished_cluster()
{
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, Some(2)).await;
    write_config(&dir, &endpoint, true);
    let config_path = dir.path().join("config.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    config["insightGroups"] = json!([["project:project"], ["project:project-two"]]);
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();

    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster_entries_for_project(
        storage.as_ref(),
        "project",
        PrivacyTier::Standard,
        ["task-a", "task-b", "task-b"],
    );
    seed_cluster_entries_for_project(
        storage.as_ref(),
        "project-two",
        PrivacyTier::Standard,
        ["task-c", "task-d", "task-d"],
    );
    embed_seeded_entries(storage.as_ref());
    let miner = worker(&dir);

    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        2
    );
    let completed = lease_candidate_job(storage.as_ref());
    miner
        .run(&storage, dir.path().to_owned(), completed)
        .await
        .unwrap();
    assert_eq!(storage.list_skill_candidates(10).unwrap().len(), 1);

    let failed = lease_candidate_job(storage.as_ref());
    assert!(matches!(
        miner
            .run(&storage, dir.path().to_owned(), failed.clone())
            .await,
        Err(EnrichmentError::Provider(_))
    ));
    assert_eq!(requests.lock().unwrap().len(), 2);
    assert_eq!(storage.list_skill_candidates(10).unwrap().len(), 1);
    assert!(
        storage
            .fail_job(
                &failed,
                crate::unix_seconds().unwrap(),
                JobErrorClass::Transient
            )
            .unwrap()
    );

    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap(),
        1
    );
    let retry = lease_candidate_job(storage.as_ref());
    miner
        .run(&storage, dir.path().to_owned(), retry)
        .await
        .unwrap();

    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_ne!(
        request_input_texts(&requests[0]),
        request_input_texts(&requests[1])
    );
    assert_eq!(
        request_input_texts(&requests[1]),
        request_input_texts(&requests[2])
    );
    assert_eq!(storage.list_skill_candidates(10).unwrap().len(), 2);
    server.abort();
}

fn cluster_of(episodes: Vec<SkillMiningEpisode>) -> SkillCluster {
    SkillCluster {
        group_scopes: Vec::new(),
        seed_ref: episodes[0].episode_id.clone(),
        support: crate::enrichment::skill_miner::SkillClusterSupport {
            episodes: episodes.len(),
            tasks: 2,
            prs: 0,
        },
        episodes,
    }
}

fn cluster_episode(
    id: String,
    task: Option<&str>,
    pr: Option<u64>,
    text_bytes: usize,
) -> SkillMiningEpisode {
    SkillMiningEpisode {
        reference: format!("mem:{id}"),
        episode_id: id.clone(),
        project: "project".into(),
        content_sha256: "a".repeat(64),
        at: "2026-12-01T00:00:00Z".into(),
        task: task.map(str::to_owned),
        pr,
        privacy_tier: PrivacyTier::Standard,
        text: "x".repeat(text_bytes),
        source: SkillMiningSource::Amem { entry_id: id },
    }
}

fn selected_sources(cluster: &SkillCluster) -> Vec<SkillCandidateSource> {
    let selected = select_inputs(cluster);
    assert!(selected.len() <= MAX_LLM_INPUT_ITEMS);
    assert!(
        selected.iter().map(|input| input.text.len()).sum::<usize>() <= MAX_LLM_INPUT_TEXT_BYTES
    );
    assert!(selected.iter().all(|input| input.id.len() <= 512));
    selected
        .iter()
        .map(|input| candidate_source(input.episode))
        .collect()
}

#[test]
fn provider_limits_never_drop_the_support_of_a_cluster() {
    // The second task is past the item limit.
    let mut episodes = (0..MAX_LLM_INPUT_ITEMS + 2)
        .map(|index| cluster_episode(format!("entry-{index}"), Some("task-a"), None, 10))
        .collect::<Vec<_>>();
    episodes.push(cluster_episode("last".into(), Some("task-b"), None, 1000));
    let sources = selected_sources(&cluster_of(episodes));
    assert_eq!(sources.len(), MAX_LLM_INPUT_ITEMS);
    assert!(supports_sources(&sources));

    // The earlier episodes fill the text budget, and only PRs give support.
    let mut episodes = (0..4)
        .map(|index| cluster_episode(format!("entry-{index}"), None, Some(1), 40_000))
        .collect::<Vec<_>>();
    episodes.push(cluster_episode("last".into(), None, Some(2), 40_000));
    assert!(supports_sources(&selected_sources(&cluster_of(episodes))));

    // One episode alone is over the text budget, and the IDs are longer than a provider accepts.
    let mut episodes = vec![cluster_episode(
        "huge".into(),
        Some("task-c"),
        None,
        MAX_LLM_INPUT_TEXT_BYTES,
    )];
    for (index, task) in ["task-a", "task-b", "task-b"].into_iter().enumerate() {
        let id = format!("{}{index}", "i".repeat(600));
        episodes.push(cluster_episode(id, Some(task), None, 10));
    }
    let sources = selected_sources(&cluster_of(episodes));
    assert_eq!(sources.len(), 3);
    assert!(supports_sources(&sources));

    // No supporting set fits, so nothing is worth a request.
    let episodes = ["task-a", "task-b", "task-b"]
        .into_iter()
        .map(|task| cluster_episode(format!("entry-{task}"), Some(task), None, 50_000))
        .collect();
    assert!(select_inputs(&cluster_of(episodes)).is_empty());
}

#[tokio::test]
async fn job_completed_without_a_request_is_drafted_when_its_cluster_is_mined_again() {
    let dir = TempDir::new().unwrap();
    let (endpoint, requests, server) = fake_llm_server(false, None).await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_cluster(
        storage.as_ref(),
        PrivacyTier::Standard,
        ["task-a", "task-b", "task-b"],
    );
    let miner = worker(&dir);
    let scan = async || {
        miner
            .scan(Arc::clone(&storage), dir.path().to_owned())
            .await
            .unwrap()
    };

    // The active recipe changed after the job was queued.
    assert_eq!(scan().await, 1);
    let mut other_recipe = worker(&dir);
    other_recipe.recipe = "0".repeat(64);
    other_recipe
        .run(
            &storage,
            dir.path().to_owned(),
            lease_candidate_job(storage.as_ref()),
        )
        .await
        .unwrap();
    assert!(requests.lock().unwrap().is_empty());

    // The cluster is gone when the job runs.
    assert_eq!(scan().await, 1);
    let lease = lease_candidate_job(storage.as_ref());
    let config_path = dir.path().join("config.json");
    let config = std::fs::read(&config_path).unwrap();
    let mut without_group: Value = serde_json::from_slice(&config).unwrap();
    without_group["insightGroups"] = json!([["project:other"]]);
    std::fs::write(&config_path, serde_json::to_vec(&without_group).unwrap()).unwrap();
    miner
        .run(&storage, dir.path().to_owned(), lease)
        .await
        .unwrap();
    assert!(requests.lock().unwrap().is_empty());

    // Both return.
    std::fs::write(&config_path, config).unwrap();
    assert_eq!(scan().await, 1);
    miner
        .run(
            &storage,
            dir.path().to_owned(),
            lease_candidate_job(storage.as_ref()),
        )
        .await
        .unwrap();
    assert_eq!(requests.lock().unwrap().len(), 1);
    assert_eq!(storage.list_skill_candidates(10).unwrap().len(), 1);
    server.abort();
}

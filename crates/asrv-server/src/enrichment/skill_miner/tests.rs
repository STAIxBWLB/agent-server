use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use asrv_storage::{
    AmemNote, ArevIngest, ArevResolution, ArevReview, EmbeddingOutcome, EmbeddingResult,
    EmbeddingStage, IndexItem, ItemKey, ItemScope, LineageScope, SkillMiningArevResolution,
    SkillMiningArevReview, SkillMiningInputs, SqliteStorageBackend, StorageBackend,
};
use axum::{Json, Router, extract::State, http::StatusCode, routing::post};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use tokio::net::TcpListener;

use super::*;

const REVIEW_SHA: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const RESOLVE_SHA: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

fn record_row(
    packet: &str,
    pr: Option<u64>,
    at: &str,
    finding_id: &str,
    pass: &str,
    disposition: &str,
    path: &str,
) -> String {
    serde_json::to_string(&crate::ingest::ArevRecordRow {
        schema: crate::ingest::AREV_EXPORT_SCHEMA.into(),
        project_id: "project".into(),
        record_id: format!("record-{packet}"),
        packet_id: packet.into(),
        pr,
        head_sha: "1111111111111111111111111111111111111111".into(),
        base_sha: None,
        merge_base_sha: None,
        verdict: "changes_requested".into(),
        at: at.into(),
        reviewer: crate::ingest::ArevReviewer {
            id: "fixture".into(),
            model_family: "fixture".into(),
            model: None,
        },
        findings: vec![crate::ingest::ArevFinding {
            id: finding_id.into(),
            pass: pass.into(),
            severity: "blocking".into(),
            disposition: disposition.into(),
            origin: "introduced".into(),
            path: Some(path.into()),
        }],
    })
    .unwrap()
}

fn review(
    packet: &str,
    pr: Option<u64>,
    at: &str,
    row: String,
    hash: &'static str,
) -> SkillMiningArevReview {
    SkillMiningArevReview {
        project: "project".into(),
        packet_id: packet.into(),
        pr,
        at: at.into(),
        content_sha256: hash.into(),
        row,
    }
}

fn resolution(
    finding_id: &str,
    pr: Option<u64>,
    at: &str,
    disposition: &str,
    hash: &'static str,
) -> SkillMiningArevResolution {
    SkillMiningArevResolution {
        project: "project".into(),
        finding_id: finding_id.into(),
        head_sha: "1111111111111111111111111111111111111111".into(),
        pr,
        at: at.into(),
        disposition: disposition.into(),
        content_sha256: hash.into(),
    }
}

#[test]
fn arev_selection_replays_the_latest_disposition_and_skips_positional_ids() {
    let inputs = SkillMiningInputs {
        arev_reviews: vec![
            review(
                "packet-old",
                Some(7),
                "2026-12-01T00:00:00.000Z",
                record_row(
                    "packet-old",
                    Some(7),
                    "2026-12-01T00:00:00.000Z",
                    "issue:repeat",
                    "privacy",
                    "open",
                    "src/old.rs",
                ),
                REVIEW_SHA,
            ),
            review(
                "packet-latest",
                Some(7),
                "2026-12-03T00:00:00.000Z",
                record_row(
                    "packet-latest",
                    Some(7),
                    "2026-12-03T00:00:00.000Z",
                    "issue:repeat",
                    "privacy",
                    "open",
                    "src/latest.rs",
                ),
                RESOLVE_SHA,
            ),
            review(
                "packet-accepted",
                Some(8),
                "2026-12-01T00:00:00.000Z",
                record_row(
                    "packet-accepted",
                    Some(8),
                    "2026-12-01T00:00:00.000Z",
                    "issue:accepted",
                    "security",
                    "fixed",
                    "src/accepted.rs",
                ),
                "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
            ),
            review(
                "packet-positional",
                Some(9),
                "2026-12-01T00:00:00.000Z",
                record_row(
                    "packet-positional",
                    Some(9),
                    "2026-12-01T00:00:00.000Z",
                    "N1",
                    "privacy",
                    "fixed",
                    "src/numbered.rs",
                ),
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
            ),
            review(
                "packet-no-pr",
                None,
                "2026-12-01T00:00:00.000Z",
                record_row(
                    "packet-no-pr",
                    None,
                    "2026-12-01T00:00:00.000Z",
                    "issue:no-pr",
                    "privacy",
                    "fixed",
                    "src/no-pr.rs",
                ),
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ),
        ],
        arev_resolutions: vec![
            resolution(
                "issue:repeat",
                Some(7),
                "2026-12-04T00:00:00.000Z",
                "fixed",
                REVIEW_SHA,
            ),
            resolution(
                "issue:accepted",
                Some(8),
                "2026-12-02T00:00:00.000Z",
                "accepted",
                RESOLVE_SHA,
            ),
            resolution(
                "N1",
                Some(9),
                "2026-12-02T00:00:00.000Z",
                "fixed",
                REVIEW_SHA,
            ),
        ],
        ..SkillMiningInputs::default()
    };
    let mut counts = SkillMiningCounts::default();
    let selected = select_arev_findings(&inputs, &mut counts);
    assert_eq!(selected.len(), 1);
    assert_eq!(selected[0].packet_id, "packet-latest");
    assert_eq!(selected[0].finding_id, "issue:repeat");
    assert_eq!(
        selected[0].descriptor,
        "privacy: issue repeat (src/latest.rs)"
    );
    assert_eq!(counts.arev_without_pr, 1);
    assert_eq!(counts.arev_positional_ids, 2);
}

fn vector_episode(
    project: &str,
    id: &str,
    time: i128,
    task: Option<&str>,
    pr: Option<u64>,
    namespace: &str,
) -> VectorEpisode {
    let reference = format!("mem:{id}");
    let episode_id = format!("{project}:{id}");
    VectorEpisode {
        episode: SkillMiningEpisode {
            reference: reference.clone(),
            episode_id: episode_id.clone(),
            project: project.into(),
            content_sha256: "a".repeat(64),
            at: format!("2026-12-{:02}T00:00:00.000Z", time + 1),
            task: task.map(str::to_owned),
            pr,
            privacy_tier: PrivacyTier::Standard,
            text: id.into(),
            source: SkillMiningSource::Amem {
                entry_id: id.into(),
            },
        },
        at_nanos: time,
        sort_ref: reference,
        sort_episode_id: episode_id,
        namespace_id: namespace.into(),
        vector: vec![1.0, 0.0],
    }
}

fn review_vector_episode(
    packet: &str,
    finding_id: &str,
    pr: u64,
    time: i128,
    vector: Vec<f32>,
) -> VectorEpisode {
    let project = "project";
    let reference = format!("review:{packet}");
    let episode_id = format!("review:{project}:{pr}:{packet}:{finding_id}");
    VectorEpisode {
        episode: SkillMiningEpisode {
            reference: reference.clone(),
            episode_id: episode_id.clone(),
            project: project.into(),
            content_sha256: "a".repeat(64),
            at: format!("2026-12-{:02}T00:00:00.000Z", time + 1),
            task: None,
            pr: Some(pr),
            privacy_tier: PrivacyTier::Private,
            text: format!("compliance: {} (src/file.rs)", finding_id.replace(':', " ")),
            source: SkillMiningSource::Arev {
                packet_id: packet.into(),
                finding_id: finding_id.into(),
            },
        },
        at_nanos: time,
        sort_ref: reference,
        sort_episode_id: episode_id,
        namespace_id: "ns".into(),
        vector,
    }
}

fn set_episode_order(candidate: &mut VectorEpisode, reference: &str, episode_id: &str) {
    candidate.episode.reference = reference.into();
    candidate.sort_ref = reference.into();
    candidate.episode.episode_id = episode_id.into();
    candidate.sort_episode_id = episode_id.into();
}

fn project_group(project: &str) -> BTreeSet<LineageScope> {
    [LineageScope::parse(&format!("project:{project}")).unwrap()]
        .into_iter()
        .collect()
}

#[test]
fn clustering_enforces_support_and_is_repeatable() {
    let group = project_group("project");
    let two = vec![
        vector_episode("project", "a", 1, Some("task-a"), Some(7), "ns"),
        vector_episode("project", "b", 2, Some("task-b"), Some(8), "ns"),
    ];
    assert!(cluster_group(&group, two, 0.90).0.is_empty());

    let one_task_one_pr = vec![
        vector_episode("project", "a", 1, Some("task-a"), Some(7), "ns"),
        vector_episode("project", "b", 2, Some("task-a"), Some(7), "ns"),
        vector_episode("project", "c", 3, Some("task-a"), Some(7), "ns"),
    ];
    assert!(cluster_group(&group, one_task_one_pr, 0.90).0.is_empty());

    let supported = vec![
        vector_episode("project", "a", 1, Some("task-a"), Some(7), "ns"),
        vector_episode("project", "b", 2, Some("task-b"), Some(7), "ns"),
        vector_episode("project", "c", 3, Some("task-b"), Some(7), "ns"),
    ];
    let first = cluster_group(&group, supported, 0.90).0;
    let repeat = cluster_group(
        &group,
        vec![
            vector_episode("project", "c", 3, Some("task-b"), Some(7), "ns"),
            vector_episode("project", "a", 1, Some("task-a"), Some(7), "ns"),
            vector_episode("project", "b", 2, Some("task-b"), Some(7), "ns"),
        ],
        0.90,
    )
    .0;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].support.episodes, 3);
    assert_eq!(first[0].support.tasks, 2);
    let signature = |clusters: &[SkillCluster]| {
        clusters
            .iter()
            .map(|cluster| {
                (
                    cluster.seed_ref.clone(),
                    cluster
                        .episodes
                        .iter()
                        .map(|episode| episode.episode_id.clone())
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(signature(&first), signature(&repeat));

    let different_namespaces = vec![
        vector_episode("project", "a", 1, Some("task-a"), Some(7), "ns-a"),
        vector_episode("project", "b", 2, Some("task-b"), Some(7), "ns-a"),
        vector_episode("project", "c", 3, Some("task-b"), Some(7), "ns-b"),
        vector_episode("project", "d", 4, Some("task-c"), Some(7), "ns-b"),
    ];
    let (separate, unsupported) = cluster_group(&group, different_namespaces, 0.90);
    assert!(separate.is_empty());
    assert_eq!(unsupported, 2);
}

#[test]
fn same_review_packet_can_seed_distinct_supported_clusters() {
    let group = project_group("project");
    let (clusters, unsupported) = cluster_group(
        &group,
        vec![
            review_vector_episode("shared-packet", "bugs:first", 7, 1, vec![1.0, 0.0]),
            review_vector_episode("packet-a", "bugs:first", 8, 2, vec![1.0, 0.0]),
            review_vector_episode("packet-b", "bugs:first", 9, 3, vec![1.0, 0.0]),
            review_vector_episode("shared-packet", "bugs:second", 7, 4, vec![0.0, 1.0]),
            review_vector_episode("packet-c", "bugs:second", 10, 5, vec![0.0, 1.0]),
            review_vector_episode("packet-d", "bugs:second", 11, 6, vec![0.0, 1.0]),
        ],
        0.90,
    );

    assert_eq!(unsupported, 0);
    assert_eq!(clusters.len(), 2);
    assert_eq!(
        clusters
            .iter()
            .map(|cluster| cluster.seed_ref.as_str())
            .collect::<Vec<_>>(),
        [
            "review:project:7:shared-packet:bugs:first",
            "review:project:7:shared-packet:bugs:second"
        ]
    );
}

#[test]
fn equal_time_episodes_sort_by_citation_ref_then_episode_id() {
    let group = project_group("project");
    let mut review_z = vector_episode("project", "one", 1, Some("task-a"), None, "ns");
    set_episode_order(&mut review_z, "review:z", "a-project:item");
    let mut shared_z = vector_episode("project", "two", 1, Some("task-b"), None, "ns");
    set_episode_order(&mut shared_z, "review:shared", "project:z");
    let mut mem_a = vector_episode("project", "three", 1, Some("task-a"), None, "ns");
    set_episode_order(&mut mem_a, "mem:a", "z-project:item");
    let mut shared_a = vector_episode("project", "four", 1, Some("task-b"), None, "ns");
    set_episode_order(&mut shared_a, "review:shared", "project:a");

    let (clusters, _) = cluster_group(&group, vec![review_z, shared_z, mem_a, shared_a], 0.90);
    assert_eq!(clusters.len(), 1);
    assert_eq!(clusters[0].seed_ref, "z-project:item");
    assert_eq!(
        clusters[0]
            .episodes
            .iter()
            .map(|episode| episode.episode_id.as_str())
            .collect::<Vec<_>>(),
        ["z-project:item", "project:a", "project:z", "a-project:item"]
    );
}

#[test]
fn projects_from_separate_groups_never_share_support() {
    let groups = [project_group("alpha"), project_group("beta")];
    let candidates = vec![
        vector_episode("alpha", "a1", 1, Some("task-a1"), None, "ns"),
        vector_episode("alpha", "a2", 2, Some("task-a2"), None, "ns"),
        vector_episode("beta", "b1", 3, Some("task-b1"), None, "ns"),
        vector_episode("beta", "b2", 4, Some("task-b2"), None, "ns"),
    ];
    let (clusters, unsupported) = cluster_groups(&groups, &candidates, 0.90);
    assert!(clusters.is_empty());
    assert_eq!(unsupported, 2);
}

#[test]
fn descriptor_model_fence_requires_a_nonempty_matching_pin() {
    assert!(require_upstream_model_pin(Some("fixture-embed")).is_ok());
    assert!(require_upstream_model_pin(None).is_err());
    assert!(require_upstream_model_pin(Some("  ")).is_err());
    assert!(upstream_model_matches(
        Some("fixture-embed"),
        Some("fixture-embed")
    ));
    assert!(!upstream_model_matches(None, Some("fixture-embed")));
    assert!(!upstream_model_matches(Some("fixture-embed"), None));
    assert!(!upstream_model_matches(
        Some("fixture-embed"),
        Some("resolved-other")
    ));
}

async fn fake_embedding_server() -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    fake_embedding_server_with_model("fixture-embed").await
}

async fn fake_embedding_server_with_model(
    response_model: &str,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    async fn embed(
        State((bodies, model)): State<(Arc<Mutex<Vec<Value>>>, String)>,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        let input = body["input"].as_array().cloned().unwrap_or_default();
        bodies.lock().unwrap().push(body);
        Json(json!({
            "model":model,
            "data":input.iter().enumerate().map(|(index, _)| json!({
                "index":index,"embedding":[1.0,0.0]
            })).collect::<Vec<_>>()
        }))
    }

    let bodies = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/v1/embeddings", post(embed))
        .with_state((Arc::clone(&bodies), response_model.to_owned()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (endpoint, bodies, server)
}

async fn fake_rejecting_embedding_server()
-> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    async fn reject(
        State(bodies): State<Arc<Mutex<Vec<Value>>>>,
        Json(body): Json<Value>,
    ) -> StatusCode {
        bodies.lock().unwrap().push(body);
        StatusCode::BAD_REQUEST
    }

    let bodies = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/v1/embeddings", post(reject))
        .with_state(Arc::clone(&bodies));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (endpoint, bodies, server)
}

fn write_config(dir: &TempDir, endpoint: &str, on_prem: bool) {
    let value = json!({
        "insightGroups":[["project:project"]],
        "skillMinerSimilarityThreshold":0.90,
        "embeddingProviders":{"fixture":{
            "endpoint":endpoint,
            "model":"fixture-embed",
            "version":"1",
            "dimensions":2,
            "onPrem":on_prem
        }}
    });
    std::fs::write(
        dir.path().join("config.json"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap();
}

fn seed_storage(storage: &dyn StorageBackend, on_prem: bool) {
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "entry-fail".into(),
    };
    let hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    storage
        .ingest_amem_notes(
            &[IndexItem {
                key: &key,
                machine_id: "fixture",
                session_id: Some("session"),
                content_sha256: hash,
                body: "stored failure example",
                privacy_tier: PrivacyTier::Standard,
            }],
            &[AmemNote {
                authored_at: "2026-12-01T00:00:00.000Z",
                kind: Some("fail"),
                task: Some("task-1"),
            }],
            100,
        )
        .unwrap();
    let namespace = EmbeddingNamespace {
        model: "fixture-embed",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &namespace, on_prem);
    storage.stage_embedding(&stage, 100).unwrap();
    let lease = storage
        .lease_next_job(100, Duration::from_secs(30))
        .unwrap()
        .unwrap();
    let candidates = storage.embedding_candidates(&stage, 16).unwrap();
    let vectors = [1.0_f32, 0.0];
    let results = candidates
        .iter()
        .map(|item| EmbeddingResult {
            item,
            outcome: EmbeddingOutcome::Written {
                values: &vectors,
                upstream_model: "fixture-embed",
            },
        })
        .collect::<Vec<_>>();
    storage
        .finish_embedding_batch(&lease, &namespace, &results, 100)
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();

    let record = record_row(
        "packet-1",
        Some(42),
        "2026-12-02T00:00:00.000Z",
        "issue:repeat",
        "privacy",
        "open",
        "src/repeat.rs",
    );
    storage
        .ingest_arev(
            &ArevIngest {
                machine_id: "fixture",
                project_id: "project",
                source: "arev:project",
                reviews: &[ArevReview {
                    packet_id: "packet-1",
                    head_sha: "1111111111111111111111111111111111111111",
                    record_id: "record-1",
                    pr: Some(42),
                    verdict: "changes_requested",
                    at: "2026-12-02T00:00:00.000Z",
                    content_sha256: REVIEW_SHA,
                    row: &record,
                }],
                resolutions: &[ArevResolution {
                    finding_id: "issue:repeat",
                    head_sha: "1111111111111111111111111111111111111111",
                    at: "2026-12-03T00:00:00.000Z",
                    disposition: "fixed",
                    pr: Some(42),
                    content_sha256: RESOLVE_SHA,
                    row: "{}",
                }],
                cursor: None,
            },
            101,
        )
        .unwrap();
}

fn ingest_duplicate_arev_descriptor(storage: &dyn StorageBackend) {
    let record = record_row(
        "packet-2",
        Some(43),
        "2026-12-04T00:00:00.000Z",
        "issue:repeat",
        "privacy",
        "fixed",
        "src/repeat.rs",
    );
    storage
        .ingest_arev(
            &ArevIngest {
                machine_id: "fixture",
                project_id: "project",
                source: "arev:project",
                reviews: &[ArevReview {
                    packet_id: "packet-2",
                    head_sha: "2222222222222222222222222222222222222222",
                    record_id: "record-2",
                    pr: Some(43),
                    verdict: "changes_requested",
                    at: "2026-12-04T00:00:00.000Z",
                    content_sha256: &"e".repeat(64),
                    row: &record,
                }],
                resolutions: &[],
                cursor: None,
            },
            102,
        )
        .unwrap();
}

#[tokio::test]
async fn onprem_embedding_uses_only_descriptor_and_reuses_cached_vector() {
    let dir = TempDir::new().unwrap();
    let (endpoint, bodies, server) = fake_embedding_server().await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_storage(storage.as_ref(), true);

    let first = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(first.counts.arev_selected, 1);
    assert_eq!(first.counts.arev_skipped_off_prem, 0);
    assert_eq!(bodies.lock().unwrap().len(), 1);
    assert_eq!(
        bodies.lock().unwrap()[0]["input"][0],
        "privacy: issue repeat (src/repeat.rs)"
    );
    assert!(
        !bodies.lock().unwrap()[0]
            .to_string()
            .contains("finding prose")
    );

    mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(bodies.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn upstream_model_mismatch_is_rejected_before_descriptor_cache_write() {
    let dir = TempDir::new().unwrap();
    let (endpoint, bodies, server) = fake_embedding_server_with_model("resolved-other").await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_storage(storage.as_ref(), true);

    let result = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned()).await;
    assert!(matches!(result, Err(SkillMiningError::Provider)));
    assert_eq!(bodies.lock().unwrap().len(), 1);

    let descriptor = "privacy: issue repeat (src/repeat.rs)";
    let hash = format!("{:x}", Sha256::digest(descriptor.as_bytes()));
    let namespace = EmbeddingNamespace {
        model: "fixture-embed",
        version: "1",
        dimensions: 2,
    };
    assert!(
        storage
            .arev_descriptor_vectors(&namespace, &[hash])
            .unwrap()
            .is_empty()
    );
    server.abort();
}

#[tokio::test]
async fn duplicate_descriptors_are_embedded_once_and_shared_by_episodes() {
    let dir = TempDir::new().unwrap();
    let (endpoint, bodies, server) = fake_embedding_server().await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_storage(storage.as_ref(), true);
    ingest_duplicate_arev_descriptor(storage.as_ref());

    let result = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(result.counts.arev_selected, 2);
    assert_eq!(bodies.lock().unwrap().len(), 1);
    assert_eq!(
        bodies.lock().unwrap()[0]["input"].as_array().unwrap().len(),
        1
    );
    assert_eq!(result.clusters.len(), 1);
    assert_eq!(result.clusters[0].support.prs, 2);

    mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(bodies.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn rejected_descriptors_are_counted_without_aborting_amem_mining() {
    let dir = TempDir::new().unwrap();
    let (endpoint, bodies, server) = fake_rejecting_embedding_server().await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_storage(storage.as_ref(), true);

    let result = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(result.counts.arev_selected, 1);
    assert_eq!(result.counts.arev_embedding_failed, 1);
    assert!(result.clusters.is_empty());
    assert_eq!(bodies.lock().unwrap().len(), 1);
    server.abort();
}

#[tokio::test]
async fn offprem_provider_skips_arev_without_a_request() {
    let dir = TempDir::new().unwrap();
    let (endpoint, bodies, server) = fake_embedding_server().await;
    write_config(&dir, &endpoint, false);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_storage(storage.as_ref(), false);

    let result = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(result.counts.arev_selected, 1);
    assert_eq!(result.counts.arev_skipped_off_prem, 1);
    assert!(bodies.lock().unwrap().is_empty());
    server.abort();
}

fn ingest_distinct_arev_descriptors(storage: &dyn StorageBackend, count: usize) {
    for index in 0..count {
        let packet = format!("batch-packet-{index}");
        let at = format!("2026-12-05T00:00:{index:02}.000Z");
        let record = record_row(
            &packet,
            Some(100 + index as u64),
            &at,
            &format!("issue:batch-case-{index}"),
            "bugs",
            "fixed",
            &format!("src/batch_{index}.rs"),
        );
        let hash = format!("{:x}", Sha256::digest(packet.as_bytes()));
        storage
            .ingest_arev(
                &ArevIngest {
                    machine_id: "fixture",
                    project_id: "project",
                    source: "arev:project",
                    reviews: &[ArevReview {
                        packet_id: &packet,
                        head_sha: "3333333333333333333333333333333333333333",
                        record_id: &format!("record-{packet}"),
                        pr: Some(100 + index as u64),
                        verdict: "changes_requested",
                        at: &at,
                        content_sha256: &hash,
                        row: &record,
                    }],
                    resolutions: &[],
                    cursor: None,
                },
                103,
            )
            .unwrap();
    }
}

/// Answers with the pinned model, except that while `fail_from` is set every
/// request from that index on reports another model, which aborts the run.
async fn fake_failing_batch_server(
    fail_from: Arc<Mutex<Option<usize>>>,
) -> (String, Arc<Mutex<Vec<Value>>>, tokio::task::JoinHandle<()>) {
    type Shared = (Arc<Mutex<Vec<Value>>>, Arc<Mutex<Option<usize>>>);
    async fn embed(
        State((bodies, fail_from)): State<Shared>,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        let input = body["input"].as_array().cloned().unwrap_or_default();
        let index = {
            let mut bodies = bodies.lock().unwrap();
            bodies.push(body);
            bodies.len() - 1
        };
        let failing = fail_from.lock().unwrap().is_some_and(|from| index >= from);
        Json(json!({
            "model": if failing { "resolved-other" } else { "fixture-embed" },
            "data":input.iter().enumerate().map(|(index, _)| json!({
                "index":index,"embedding":[1.0,0.0]
            })).collect::<Vec<_>>()
        }))
    }

    let bodies = Arc::new(Mutex::new(Vec::new()));
    let app = Router::new()
        .route("/v1/embeddings", post(embed))
        .with_state((Arc::clone(&bodies), fail_from));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (endpoint, bodies, server)
}

#[tokio::test]
async fn descriptors_embed_in_worker_batches_and_resume_after_a_failed_batch() {
    let dir = TempDir::new().unwrap();
    let fail_from = Arc::new(Mutex::new(Some(1)));
    let (endpoint, bodies, server) = fake_failing_batch_server(Arc::clone(&fail_from)).await;
    write_config(&dir, &endpoint, true);
    let storage: Arc<dyn StorageBackend> =
        Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    seed_storage(storage.as_ref(), true);
    ingest_distinct_arev_descriptors(storage.as_ref(), 20);
    let batch = crate::embed_worker::BATCH_SIZE as usize;
    let sizes = |bodies: &Arc<Mutex<Vec<Value>>>| {
        bodies
            .lock()
            .unwrap()
            .iter()
            .map(|body| body["input"].as_array().unwrap().len())
            .collect::<Vec<_>>()
    };

    // 21 distinct descriptors: the first batch is stored, the second fails.
    let result = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned()).await;
    assert!(matches!(result, Err(SkillMiningError::Provider)));
    assert_eq!(sizes(&bodies), [batch, 21 - batch]);
    let namespace = EmbeddingNamespace {
        model: "fixture-embed",
        version: "1",
        dimensions: 2,
    };
    let first: Vec<String> = bodies.lock().unwrap()[0]["input"]
        .as_array()
        .unwrap()
        .iter()
        .map(|text| format!("{:x}", Sha256::digest(text.as_str().unwrap().as_bytes())))
        .collect();
    assert_eq!(
        storage
            .arev_descriptor_vectors(&namespace, &first)
            .unwrap()
            .len(),
        batch
    );

    *fail_from.lock().unwrap() = None;
    let resumed = mine_skill_clusters(Arc::clone(&storage), dir.path().to_owned())
        .await
        .unwrap();
    assert_eq!(resumed.counts.arev_selected, 21);
    assert_eq!(sizes(&bodies), [batch, 21 - batch, 21 - batch]);
    assert!(sizes(&bodies).iter().all(|size| *size <= batch));
    server.abort();
}

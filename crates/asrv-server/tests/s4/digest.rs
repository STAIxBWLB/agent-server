use super::*;
use asrv_storage::{
    AhubEvent, AhubIngest, AmemNote, IndexItem, ItemKey, ItemScope, LineageScope, NewProposal,
    NewSkillCandidate, NewSkillCandidateJob, PrivacyTier, ProposalKind, ProposalProducer,
    ProposalSourceRef, ProposalTarget, SkillCandidateKind, SkillCandidateProducer,
    SkillCandidateSource, SkillCandidateSourceKind, StorageBackend, skill_candidate_group_sha256,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::time::Duration;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use tower::ServiceExt;

const PAGE: &str = include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl");
const PROJECT: &str = "local:0123456789abcdef";
const OTHER_PROJECT: &str = "local:fedcba9876543210";
const EPOCH: &str = "59e49638dfc77f63dfffdd05cbdd1119";

fn at(offset: OffsetDateTime) -> String {
    offset.format(&Rfc3339).unwrap()
}

fn seed_row(storage: &dyn StorageBackend, project: &str, machine: &str, row: Value) {
    let encoded = serde_json::to_string(&row).unwrap();
    let epoch = row["epoch"].as_str().unwrap().to_owned();
    let offset = row["offset"].as_u64().unwrap();
    let at = row["at"].as_str().unwrap().to_owned();
    let kind = row["kind"].as_str().unwrap().to_owned();
    let task_id = row["taskId"].as_u64();
    let turn_id = row["turnId"].as_str().map(str::to_owned);
    let sha = format!("{:064x}", offset + 1);
    let event = AhubEvent {
        epoch: &epoch,
        offset,
        at: &at,
        kind: &kind,
        task_id,
        turn_id: turn_id.as_deref(),
        pii: row["pii"].as_bool().unwrap_or(false),
        private: row["private"].as_bool().unwrap_or(false),
        legacy_sha256: &[],
        content_sha256: &sha,
        row: &encoded,
    };
    let source = format!("ahub:{project}");
    storage
        .ingest_ahub(
            &AhubIngest {
                losses: &[],
                machine_id: machine,
                project_id: project,
                source: &source,
                events: std::slice::from_ref(&event),
                cursor: None,
            },
            1,
        )
        .unwrap();
}

fn event_row(
    project: &str,
    epoch: &str,
    offset: u64,
    at: &str,
    kind: &str,
    task_id: Option<u64>,
    extras: Value,
) -> Value {
    let mut row = json!({
        "schema":"agent-hub.events-export/v1",
        "projectId":project,
        "epoch":epoch,
        "offset":offset,
        "at":at,
        "kind":kind,
        "pii":false,
        "private":false
    });
    if let Some(task_id) = task_id {
        row["taskId"] = json!(task_id);
    }
    for (key, value) in extras.as_object().unwrap() {
        row[key] = value.clone();
    }
    row
}

fn seed_amem_and_candidates(
    storage: &dyn StorageBackend,
    project: &str,
    candidate_count: usize,
    base_time: i64,
) {
    let project_hash = format!("{:x}", Sha256::digest(project.as_bytes()));
    let ids = (0..3)
        .map(|index| format!("{}{:x}", &project_hash[..31], index))
        .collect::<Vec<_>>();
    let tasks = ["task-a", "task-b", "task-b"];
    let keys = ids
        .iter()
        .map(|id| ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: id.clone(),
        })
        .collect::<Vec<_>>();
    let bodies = ["failure a", "failure b", "failure c"];
    let hashes = bodies
        .iter()
        .map(|body| format!("{:x}", Sha256::digest(body.as_bytes())))
        .collect::<Vec<_>>();
    let items = keys
        .iter()
        .enumerate()
        .map(|(index, key)| IndexItem {
            key,
            machine_id: "digest-machine",
            session_id: Some("digest-session"),
            content_sha256: &hashes[index],
            body: bodies[index],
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

    let scopes = vec![LineageScope::parse(&format!("project:{project}")).unwrap()];
    let group_sha256 = skill_candidate_group_sha256(&scopes);
    for index in 0..candidate_count {
        let recipe = format!("{:064x}", index + 1);
        let seed_ref = format!("mem:{}", ids[0]);
        let now = base_time + index as i64 * 2;
        storage
            .queue_skill_candidate_job(
                &NewSkillCandidateJob {
                    dedupe_key: format!("digest-{project}-{index}"),
                    group_scopes: scopes.clone(),
                    group_sha256: group_sha256.clone(),
                    seed_ref: seed_ref.clone(),
                    cluster_sha256: "e".repeat(64),
                    recipe: recipe.clone(),
                },
                now,
            )
            .unwrap()
            .unwrap();
        let lease = storage
            .lease_enrichment_job(now, Duration::from_secs(30), true, true, true, true)
            .unwrap()
            .unwrap();
        storage
            .finish_skill_candidate_job(
                &lease,
                Some(&NewSkillCandidate {
                    group_scopes: scopes.clone(),
                    group_sha256: group_sha256.clone(),
                    seed_ref,
                    recipe,
                    kind: SkillCandidateKind::Skill,
                    draft: "Recurring failure candidate".into(),
                    sources: (0..3)
                        .map(|source_index| SkillCandidateSource {
                            kind: SkillCandidateSourceKind::Amem,
                            reference: format!("mem:{}", ids[source_index]),
                            finding_id: None,
                            project: project.into(),
                            content_sha256: hashes[source_index].clone(),
                            episode_id: format!("{project}:episode-{source_index}"),
                            task: Some(tasks[source_index].into()),
                            pr: None,
                        })
                        .collect(),
                    privacy_tier: PrivacyTier::Private,
                    producer: SkillCandidateProducer {
                        provider: "fixture".into(),
                        model: "fixture-model".into(),
                        version: "1".into(),
                        prompt_sha256: "f".repeat(64),
                        created_at: now + 1,
                    },
                }),
                now + 1,
            )
            .unwrap();
    }

    let source = ProposalSourceRef {
        kind: ProposalTarget::Amem,
        id: ids[0].clone(),
        sha256: hashes[0].clone(),
    };
    storage
        .insert_proposal(&NewProposal {
            privacy_tier: None,
            target: ProposalTarget::Amem,
            scope: project.into(),
            kind: ProposalKind::Consolidate,
            producer: ProposalProducer {
                provider: "fixture".into(),
                model: "fixture-model".into(),
                version: "1".into(),
                prompt_sha256: "1".repeat(64),
                created_at: "2026-12-12T00:00:00Z".into(),
            },
            source_refs: vec![source],
            expected_sha: None,
            entry_id: Some(ids[0].clone()),
            payload: json!({"text":"Consolidated draft"}),
            uncertainty: None,
            competing_interpretations: Vec::new(),
        })
        .unwrap();
}

#[tokio::test]
async fn digest_is_owner_only_group_fenced_and_preserves_unknown_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let owner = crate::create_token(dir.path(), None)
        .unwrap()
        .token
        .unwrap();
    let machine = crate::rotate_token(dir.path(), "fixture", Some("fixture"), None)
        .unwrap()
        .token
        .unwrap();
    std::fs::write(
        dir.path().join("config.json"),
        json!({"insightGroups":[[format!("project:{PROJECT}")],[format!("project:{OTHER_PROJECT}")]]}).to_string(),
    )
    .unwrap();
    let backend = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
    let storage: Arc<dyn StorageBackend> = backend.clone();
    let clock = OffsetDateTime::now_utc();
    let now = OffsetDateTime::from_unix_timestamp(clock.unix_timestamp()).unwrap();
    let current_at = at(now);
    let old_at = at(now - time::Duration::days(8));

    for line in PAGE.lines() {
        let mut row: Value = serde_json::from_str(line).unwrap();
        if row.get("type").is_some() {
            continue;
        }
        row["at"] = json!(current_at);
        seed_row(backend.as_ref(), PROJECT, "machine-one", row);
    }
    let old_task = event_row(
        PROJECT,
        EPOCH,
        500,
        &current_at,
        "task",
        Some(22),
        json!({}),
    );
    seed_row(backend.as_ref(), PROJECT, "machine-one", old_task);
    let old_usage = event_row(
        PROJECT,
        EPOCH,
        501,
        &current_at,
        "usage",
        None,
        json!({"usage":{"inputTokens":6,"outputTokens":3,"totalTokens":9}}),
    );
    seed_row(backend.as_ref(), PROJECT, "machine-one", old_usage);
    seed_row(
        backend.as_ref(),
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            502,
            "not-a-time",
            "task",
            Some(99),
            json!({"event":"assigned","state":"in_progress","class":"implement"}),
        ),
    );
    seed_row(
        backend.as_ref(),
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            600,
            &old_at,
            "task",
            Some(41),
            json!({"event":"assigned","state":"in_progress","class":"implement"}),
        ),
    );
    seed_row(
        backend.as_ref(),
        PROJECT,
        "machine-two",
        event_row(
            "local:0123456789abcdef",
            "69e49638dfc77f63dfffdd05cbdd1119",
            601,
            &current_at,
            "task",
            Some(41),
            json!({"event":"done","state":"approved","class":"implement"}),
        ),
    );
    seed_row(
        backend.as_ref(),
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            602,
            "not-a-time",
            "usage",
            None,
            json!({"usage":{"inputTokens":8,"outputTokens":2,"totalTokens":10}}),
        ),
    );
    seed_row(
        backend.as_ref(),
        OTHER_PROJECT,
        "other-machine",
        event_row(
            OTHER_PROJECT,
            EPOCH,
            700,
            &current_at,
            "usage",
            None,
            json!({"provider":"other-provider","servedModel":"other-model","usage":{"totalTokens":2}}),
        ),
    );
    seed_amem_and_candidates(backend.as_ref(), PROJECT, 1, 100);
    seed_amem_and_candidates(backend.as_ref(), OTHER_PROJECT, 100, 1_000);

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
    let request = |token: &str, uri: &str| {
        axum::http::Request::builder()
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap()
    };
    let denied = app
        .clone()
        .oneshot(request(&machine, "/v1/insights/digest?window=7d"))
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    let denied_body = axum::body::to_bytes(denied.into_body(), 16 * 1024)
        .await
        .unwrap();
    let denied_json: Value = serde_json::from_slice(&denied_body).unwrap();
    assert_eq!(denied_json["error"], "owner_required");
    assert!(denied_json["cause"].is_string());
    assert!(denied_json["nextStep"].is_string());

    let response = app
        .clone()
        .oneshot(request(&owner, "/v1/insights/digest?window=7d"))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(response.into_body(), 128 * 1024)
        .await
        .unwrap();
    let digest: Value = serde_json::from_slice(&bytes).unwrap();
    let groups = digest["groups"].as_array().unwrap();
    assert_eq!(groups.len(), 2);
    let group = groups
        .iter()
        .find(|group| group["projects"][0] == PROJECT)
        .unwrap();
    assert_eq!(group["throughput"]["completed"], Value::Null);
    assert_eq!(group["throughput"]["knownCompleted"], 2);
    assert_eq!(group["unknownMetadata"]["taskEventRows"], 1);
    assert_eq!(group["unknownMetadata"]["taskStateRows"], 1);
    assert_eq!(group["unknownMetadata"]["taskClassRows"], 1);
    assert_eq!(group["unknownMetadata"]["taskTimestampRows"], 1);
    assert_eq!(group["unknownMetadata"]["usageProviderRows"], 1);
    assert_eq!(group["unknownMetadata"]["usageModelRows"], 1);
    assert_eq!(group["unknownMetadata"]["usageTimestampRows"], 1);
    assert_eq!(group["unknownCurrentTaskStates"], 2);
    assert_eq!(group["usage"][0]["provider"], Value::Null);
    assert_eq!(group["usage"][0]["servedModel"], Value::Null);
    assert_eq!(group["usage"][0]["totalTokens"], 9);
    let exported_usage = group["usage"]
        .as_array()
        .unwrap()
        .iter()
        .find(|usage| {
            usage["provider"] == "synthetic-provider" && usage["servedModel"] == "synthetic-model-1"
        })
        .unwrap();
    assert_eq!(exported_usage["totalTokens"], 17);
    assert_eq!(group["usage"][0]["spendUsd"], Value::Null);
    assert_eq!(group["failureClusters"].as_array().unwrap().len(), 1);
    assert_eq!(group["failureClusters"][0]["occurrences"], 3);
    assert_eq!(group["consolidationProposals"].as_array().unwrap().len(), 1);
    assert_eq!(group["consolidationProposals"][0]["margin"], Value::Null);
    assert_eq!(group["stalledTasks"].as_array().unwrap().len(), 1);
    assert_eq!(group["stalledTasks"][0]["taskId"], 41);
    assert_eq!(group["stalledTasks"][0]["machineId"], "machine-one");
    assert!(
        group["usage"]
            .as_array()
            .unwrap()
            .iter()
            .all(|usage| usage["provider"] != "other-provider")
    );
    let other = groups
        .iter()
        .find(|group| group["projects"][0] == OTHER_PROJECT)
        .unwrap();
    assert_eq!(other["usage"][0]["provider"], "other-provider");
    assert_eq!(other["failureClusters"].as_array().unwrap().len(), 10);

    let invalid = app
        .clone()
        .oneshot(request(&owner, "/v1/insights/digest?window=0d"))
        .await
        .unwrap();
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let invalid_body = axum::body::to_bytes(invalid.into_body(), 16 * 1024)
        .await
        .unwrap();
    let invalid_json: Value = serde_json::from_slice(&invalid_body).unwrap();
    assert_eq!(invalid_json["error"], "invalid_digest_query");
    assert!(invalid_json["cause"].is_string());
    assert!(invalid_json["nextStep"].is_string());

    std::fs::write(dir.path().join("config.json"), "{").unwrap();
    let invalid_groups = app
        .oneshot(request(&owner, "/v1/insights/digest?window=7d"))
        .await
        .unwrap();
    assert_eq!(invalid_groups.status(), StatusCode::SERVICE_UNAVAILABLE);
    let invalid_groups_body = axum::body::to_bytes(invalid_groups.into_body(), 16 * 1024)
        .await
        .unwrap();
    let invalid_groups_json: Value = serde_json::from_slice(&invalid_groups_body).unwrap();
    assert_eq!(invalid_groups_json["error"], "invalid_insight_groups");
    assert!(invalid_groups_json["cause"].is_string());
    assert!(invalid_groups_json["nextStep"].is_string());
}

#[test]
fn digest_counts_task_state_transitions_including_external_merge_adoptions() {
    let dir = tempfile::tempdir().unwrap();
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    let generated_time = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap()
        + time::Duration::milliseconds(500);
    let started_at = at(generated_time - time::Duration::hours(1));
    let completed_at = at(generated_time - time::Duration::minutes(30));
    let repeated_at = at(generated_time - time::Duration::minutes(10));

    for (offset, time, task_id, extras) in [
        (
            901,
            started_at.as_str(),
            81,
            json!({"event":"assigned","state":"in_progress","class":"implement"}),
        ),
        (
            902,
            completed_at.as_str(),
            81,
            json!({"event":"merged outside the hub","state":"approved","class":"implement"}),
        ),
        (
            903,
            repeated_at.as_str(),
            81,
            json!({"event":"updated","state":"approved","class":"implement"}),
        ),
        (
            904,
            started_at.as_str(),
            82,
            json!({"event":"assigned","state":"in_progress","class":"test"}),
        ),
        (
            905,
            completed_at.as_str(),
            82,
            json!({"event":"status changed","state":"approved","class":"test"}),
        ),
        (
            906,
            started_at.as_str(),
            83,
            json!({"event":"assigned","state":"in_progress","class":"review"}),
        ),
        (
            907,
            completed_at.as_str(),
            83,
            json!({"event":"cancelled","state":"cancelled","class":"review"}),
        ),
    ] {
        seed_row(
            &storage,
            PROJECT,
            "machine-one",
            event_row(PROJECT, EPOCH, offset, time, "task", Some(task_id), extras),
        );
    }

    let groups = vec![BTreeSet::from([LineageScope::parse(&format!(
        "project:{PROJECT}"
    ))
    .unwrap()])];
    let digest = crate::digest::build_digest(&storage, &groups, "7d", generated_time).unwrap();
    let group = &digest.groups[0];

    assert_eq!(group.throughput.completed, Some(2));
    assert_eq!(group.throughput.known_completed, 2);
    assert_eq!(group.throughput.cancelled, Some(1));
    assert_eq!(group.throughput.known_cancelled, 1);
    assert_eq!(group.throughput.by_class.len(), 3);
    assert_eq!(group.unknown_metadata.task_event_rows, 0);
    assert_eq!(group.unknown_metadata.task_state_rows, 0);
}

#[test]
fn digest_keeps_unreported_total_tokens_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    let generated_time = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
    let usage_at = at(generated_time - time::Duration::minutes(30));
    seed_row(
        &storage,
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            1_001,
            &usage_at,
            "usage",
            None,
            json!({
                "provider":"jcode",
                "servedModel":"reported-model",
                "usage":{"inputTokens":12,"outputTokens":5}
            }),
        ),
    );

    let groups = vec![BTreeSet::from([LineageScope::parse(&format!(
        "project:{PROJECT}"
    ))
    .unwrap()])];
    let digest = crate::digest::build_digest(&storage, &groups, "7d", generated_time).unwrap();
    let usage = &digest.groups[0].usage[0];

    assert_eq!(usage.input_tokens, Some(12));
    assert_eq!(usage.output_tokens, Some(5));
    assert_eq!(usage.total_tokens, None);
    assert_eq!(usage.total_token_unknown_rows, 1);
}

#[test]
fn digest_reads_every_page_of_every_project() {
    let dir = tempfile::tempdir().unwrap();
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    let generated_time = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
    let usage_at = at(generated_time - time::Duration::minutes(30));
    // One project ends on a page boundary, the other just past one.
    let projects = [("example/first", 256), ("example/second", 257)];
    for (project, rows) in projects {
        for offset in 0..rows {
            let usage = json!({"usage":{"totalTokens":1}});
            let row = event_row(project, EPOCH, offset, &usage_at, "usage", None, usage);
            seed_row(&storage, project, "machine-one", row);
        }
    }
    let group = projects
        .map(|(project, _)| LineageScope::parse(&format!("project:{project}")).unwrap())
        .into();
    let digest = crate::digest::build_digest(&storage, &[group], "7d", generated_time).unwrap();
    assert_eq!(digest.groups[0].usage[0].total_tokens, Some(513));
}

#[test]
fn digest_uses_fractional_now_and_future_task_state() {
    let dir = tempfile::tempdir().unwrap();
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    let generated_time = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap()
        + time::Duration::milliseconds(750);
    let old_at = at(generated_time - time::Duration::days(8));
    let current_at = at(generated_time - time::Duration::milliseconds(250));
    let future_at = at(generated_time + time::Duration::milliseconds(125));

    seed_row(
        &storage,
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            801,
            &old_at,
            "task",
            Some(77),
            json!({"event":"assigned","state":"in_progress","class":"implement"}),
        ),
    );
    seed_row(
        &storage,
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            802,
            &future_at,
            "task",
            Some(77),
            json!({"event":"done","state":"approved","class":"implement"}),
        ),
    );
    seed_row(
        &storage,
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            803,
            &current_at,
            "task",
            Some(78),
            json!({"event":"done","state":"approved","class":"implement"}),
        ),
    );
    seed_row(
        &storage,
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            804,
            &current_at,
            "usage",
            None,
            json!({
                "provider":"current-provider",
                "servedModel":"current-model",
                "usage":{"totalTokens":9}
            }),
        ),
    );
    seed_row(
        &storage,
        PROJECT,
        "machine-one",
        event_row(
            PROJECT,
            EPOCH,
            805,
            &future_at,
            "usage",
            None,
            json!({
                "provider":"future-provider",
                "servedModel":"future-model",
                "usage":{"totalTokens":100}
            }),
        ),
    );

    let groups = vec![BTreeSet::from([LineageScope::parse(&format!(
        "project:{PROJECT}"
    ))
    .unwrap()])];
    let digest = crate::digest::build_digest(&storage, &groups, "7d", generated_time).unwrap();
    let group = &digest.groups[0];

    assert_eq!(digest.generated_at, at(generated_time));
    assert_eq!(group.throughput.known_completed, 1);
    assert_eq!(group.throughput.completed, Some(1));
    assert!(group.stalled_tasks.is_empty());
    assert_eq!(group.usage.len(), 1);
    assert_eq!(group.usage[0].provider.as_deref(), Some("current-provider"));
    assert_eq!(
        group.usage[0].served_model.as_deref(),
        Some("current-model")
    );
    assert_eq!(group.usage[0].events, 1);
    assert_eq!(group.usage[0].total_tokens, Some(9));
}

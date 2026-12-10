use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;

use asrv_storage::{
    IndexItem, ItemKey, ItemScope, LlmUsageStatus, PrivacyTier, ProposalQuery, ProposalStatus,
    SqliteStorageBackend,
};
use axum::{Json, Router, routing::post};
use tokio::{net::TcpListener, task::JoinHandle};

use super::*;

struct Fixture {
    dir: tempfile::TempDir,
    storage: Arc<dyn StorageBackend>,
    requests: Arc<AtomicUsize>,
    outputs: Arc<Mutex<Value>>,
    model: Arc<Mutex<String>>,
    task: JoinHandle<()>,
    endpoint: String,
    stall: Arc<AtomicBool>,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let outputs = Arc::new(Mutex::new(json!([])));
        let count = Arc::clone(&requests);
        let items = Arc::clone(&outputs);
        let model = Arc::new(Mutex::new(String::from("served-model")));
        let served_model = Arc::clone(&model);
        let stall = Arc::new(AtomicBool::new(false));
        let stalled = Arc::clone(&stall);
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                count.fetch_add(1, Ordering::Relaxed);
                let content = json!({"items":items.lock().unwrap().clone()}).to_string();
                let model = served_model.lock().unwrap().clone();
                let stalled = stalled.load(Ordering::Relaxed);
                async move {
                    if stalled {
                        tokio::time::sleep(Duration::from_secs(3600)).await;
                    }
                    Json(json!({
                        "model":model, "usage":{"prompt_tokens":9,"completion_tokens":4},
                        "choices":[{"finish_reason":"stop","message":{"content":content}}]
                    }))
                }
            }),
        );
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            dir,
            storage,
            requests,
            outputs,
            model,
            task,
            endpoint,
            stall,
        }
    }

    fn config(&self, on_prem: bool, version: &str) -> VmemEnricher {
        std::fs::write(self.dir.path().join("config.json"), json!({
            "activeVmemEnrichment":"fixture",
            "llmProviders":{"fixture":{
                "endpoint":self.endpoint, "model":"requested-model", "version":version,
                "onPrem":on_prem,"allowGatewayFallback":false,"acceptedResponseModels":["served-model"]
            }}
        }).to_string()).unwrap();
        VmemEnricher::load(self.dir.path()).unwrap().unwrap()
    }

    fn seed(&self, vault: &str, stem: &str, content: &str, tier: PrivacyTier) -> String {
        let key = ItemKey {
            scope: ItemScope::Vmem,
            scope_id: vault.into(),
            item_id: stem.into(),
        };
        let hash = format!("{:x}", Sha256::digest(content));
        self.storage
            .upsert_items(&[IndexItem {
                key: &key,
                machine_id: "test",
                session_id: None,
                content_sha256: &hash,
                body: content,
                privacy_tier: tier,
            }])
            .unwrap();
        hash
    }

    fn next(&self) -> Option<JobLease> {
        self.storage
            .lease_next_job(now().unwrap(), Duration::from_secs(45))
            .unwrap()
    }

    fn pending(&self) -> Vec<asrv_storage::Proposal> {
        self.storage
            .list_proposals(&ProposalQuery {
                target: ProposalTarget::Vmem,
                scope: "vault".into(),
                status: ProposalStatus::Pending,
                after_id: 0,
                limit: 50,
            })
            .unwrap()
            .items
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn artifact(artifact: Value) -> Value {
    json!({"artifact":artifact,"sourceRefs":["source"]})
}

#[tokio::test]
async fn quote_verification_and_same_vault_links_precede_proposal_creation() {
    let fixture = Fixture::new().await;
    let source_sha = fixture.seed(
        "vault",
        "source",
        "The source says 2026.",
        PrivacyTier::Standard,
    );
    fixture.seed(
        "other",
        "foreign",
        "Target exists elsewhere.",
        PrivacyTier::Standard,
    );
    let worker = fixture.config(true, "1");
    *fixture.outputs.lock().unwrap() = json!([
        artifact(json!({"kind":"infer_link","target":"missing","rationale":"A nonexistent note."})),
        artifact(
            json!({"kind":"infer_link","target":"foreign","rationale":"A note outside this vault."})
        ),
        artifact(
            json!({"kind":"assertion","subject":"s:source","relation":"year","value":"2027","evidenceQuote":"The source says 2027."})
        ),
    ]);
    worker.queue(fixture.storage.as_ref()).unwrap();
    worker
        .run(&fixture.storage, fixture.next().unwrap())
        .await
        .unwrap();
    assert!(fixture.pending().is_empty());
    let unrelated = fixture.next().unwrap();
    fixture
        .storage
        .finish_vmem_enrichment(&unrelated, &[], now().unwrap())
        .unwrap();

    let target_sha = fixture.seed("vault", "target", "Related note.", PrivacyTier::Standard);
    let worker = fixture.config(true, "2");
    *fixture.outputs.lock().unwrap() = json!([
        artifact(json!({"kind":"summary","text":"The note records a year."})),
        artifact(json!({"kind":"infer_link","target":"target","rationale":"Related subject."})),
        artifact(
            json!({"kind":"assertion","subject":"s:source","relation":"year","value":"2026","evidenceQuote":"says 2026.","validFrom":"2026-01-01"})
        ),
    ]);
    worker.queue(fixture.storage.as_ref()).unwrap();
    // Only leases for source can validate the fake's sourceRefs.
    let mut second_run = None;
    for _ in 0..3 {
        let lease = fixture.next().unwrap();
        let input = fixture
            .storage
            .vmem_enrichment_input(&lease, now().unwrap())
            .unwrap()
            .unwrap();
        if input.stem == "source" {
            worker.run(&fixture.storage, lease.clone()).await.unwrap();
            second_run = Some(lease.id);
            break;
        }
        fixture
            .storage
            .finish_vmem_enrichment(&lease, &[], now().unwrap())
            .unwrap();
    }
    let proposals = fixture.pending();
    assert_eq!(proposals.len(), 3);
    for proposal in &proposals {
        let draft = &proposal.draft;
        assert_eq!(proposal.origin, asrv_storage::ProposalOrigin::ModelDerived);
        assert_eq!(draft.expected_sha.as_deref(), Some(source_sha.as_str()));
        assert_eq!(draft.producer.provider, "fixture");
        assert_eq!(draft.producer.model, "served-model");
        assert_eq!(draft.producer.version, "2");
        assert_eq!(draft.producer.prompt_sha256, worker.prompt_sha256);
        assert!(draft.producer.created_at.ends_with(".000Z"));
        assert_eq!(draft.source_refs[0], vmem_ref("source", &source_sha));
    }
    assert_eq!(
        proposals[1].draft.source_refs[1],
        vmem_ref("target", &target_sha)
    );
    assert_eq!(proposals[2].draft.payload["evidenceQuote"], "says 2026.");
    assert_eq!(
        fixture
            .storage
            .llm_usage_for_job(second_run.unwrap())
            .unwrap()[0]
            .status,
        LlmUsageStatus::Generated
    );
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 2);
}

#[tokio::test]
async fn restricted_vmem_jobs_abstain_without_off_prem_requests() {
    let fixture = Fixture::new().await;
    fixture.seed("vault", "private", "Private text", PrivacyTier::Private);
    fixture.seed("vault", "pii", "Sensitive text", PrivacyTier::Pii);
    let worker = fixture.config(false, "1");
    worker.queue(fixture.storage.as_ref()).unwrap();
    for _ in 0..2 {
        let lease = fixture.next().unwrap();
        worker.run(&fixture.storage, lease.clone()).await.unwrap();
        let usage = fixture.storage.llm_usage_for_job(lease.id).unwrap();
        assert_eq!(usage.len(), 1);
        assert_eq!(usage[0].status, LlmUsageStatus::OffPrem);
    }
    worker.queue(fixture.storage.as_ref()).unwrap();
    assert!(fixture.next().is_none());
    assert!(fixture.pending().is_empty());
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn deterministic_enrichment_errors_dead_letter_once_per_revision() {
    let fixture = Fixture::new().await;
    fixture.seed(
        "vault",
        "source",
        "A note for model verification.",
        PrivacyTier::Standard,
    );
    fixture.seed(
        "vault",
        "oversized",
        &"x".repeat(128 * 1024 + 1),
        PrivacyTier::Standard,
    );
    let worker = fixture.config(true, "1");
    worker.queue(fixture.storage.as_ref()).unwrap();

    let mut expected = Vec::new();
    for (stem, class, status) in [
        (
            "source",
            JobErrorClass::ProviderModelMismatch,
            LlmUsageStatus::ProviderModelMismatch,
        ),
        (
            "oversized",
            JobErrorClass::EnrichmentInput,
            LlmUsageStatus::InvalidInput,
        ),
    ] {
        let lease = fixture.next().unwrap();
        let input = fixture
            .storage
            .vmem_enrichment_input(&lease, now().unwrap())
            .unwrap()
            .unwrap();
        assert_eq!(input.stem, stem);
        *fixture.model.lock().unwrap() = if stem == "source" {
            "wrong-model"
        } else {
            "served-model"
        }
        .into();
        *fixture.outputs.lock().unwrap() =
            json!([{"artifact":{"kind":"unknown"},"sourceRefs":[stem]}]);
        let error = worker
            .run(&fixture.storage, lease.clone())
            .await
            .unwrap_err();
        assert_eq!(error.job_class(), class);
        assert!(
            fixture
                .storage
                .fail_job(&lease, now().unwrap(), error.job_class())
                .unwrap()
        );
        assert_eq!(
            fixture.storage.llm_usage_for_job(lease.id).unwrap()[0].status,
            status
        );
        expected.push((lease.id, class, 1));
    }
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 1);
    assert!(fixture.pending().is_empty());
    let dead = fixture.storage.list_dead_letter_jobs(10).unwrap();
    assert_eq!(
        dead.into_iter()
            .map(|job| (job.id, job.error, job.attempts))
            .collect::<Vec<_>>(),
        expected
    );
    let future = now().unwrap() + 600;
    let recipe = VmemEnrichmentRecipe {
        fingerprint: &worker.recipe,
    };
    fixture
        .storage
        .queue_vmem_enrichment(&recipe, future)
        .unwrap();
    assert!(
        fixture
            .storage
            .lease_next_job(future, Duration::from_secs(45))
            .unwrap()
            .is_none()
    );

    fixture.seed(
        "vault",
        "source",
        "Changed revision.",
        PrivacyTier::Standard,
    );
    fixture
        .storage
        .queue_vmem_enrichment(&recipe, future)
        .unwrap();
    assert!(
        fixture
            .storage
            .lease_next_job(future, Duration::from_secs(45))
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn credential_failure_requeues_all_affected_revisions_after_key_repair() {
    let fixture = Fixture::new().await;
    for stem in ["one", "two", "three"] {
        fixture.seed("vault", stem, "A note", PrivacyTier::Standard);
    }
    let unkeyed = fixture.config(false, "1");
    let config_path = fixture.dir.path().join("config.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    config["llmProviders"]["fixture"]["keyFile"] = json!("fixture.key");
    std::fs::write(&config_path, config.to_string()).unwrap();
    let worker = VmemEnricher::load(fixture.dir.path()).unwrap().unwrap();
    assert_eq!(worker.recipe, unkeyed.recipe);

    worker.queue(fixture.storage.as_ref()).unwrap();
    let mut ids = Vec::new();
    for _ in 0..3 {
        let lease = fixture.next().unwrap();
        ids.push(lease.id);
        let error = worker
            .run(&fixture.storage, lease.clone())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            EnrichmentError::Provider(ProviderError::Credential)
        ));
        assert_eq!(error.job_class(), JobErrorClass::EnrichmentAuth);
        assert!(
            fixture
                .storage
                .fail_job(&lease, now().unwrap(), error.job_class())
                .unwrap()
        );
    }
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.storage.list_dead_letter_jobs(10).unwrap().len(), 3);
    assert!(fixture.next().is_none());

    std::fs::write(fixture.dir.path().join("fixture.key"), "fixed-fixture-key").unwrap();
    let eligible_at = now().unwrap() + 600;
    fixture
        .storage
        .queue_vmem_enrichment(
            &VmemEnrichmentRecipe {
                fingerprint: &worker.recipe,
            },
            eligible_at,
        )
        .unwrap();
    for id in ids {
        let lease = fixture
            .storage
            .lease_next_job(eligible_at, Duration::from_secs(45))
            .unwrap()
            .unwrap();
        assert_eq!(lease.id, id);
        assert_eq!(lease.attempt, 2);
        worker.run(&fixture.storage, lease).await.unwrap();
        let usage = fixture.storage.llm_usage_for_job(id).unwrap();
        assert_eq!(usage[0].status, LlmUsageStatus::ProviderError);
        assert_eq!(usage[1].status, LlmUsageStatus::Generated);
    }
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 3);
    assert!(
        fixture
            .storage
            .list_dead_letter_jobs(10)
            .unwrap()
            .is_empty()
    );
    for status in [
        reqwest::StatusCode::UNAUTHORIZED,
        reqwest::StatusCode::FORBIDDEN,
    ] {
        assert_eq!(
            EnrichmentError::from(ProviderError::Client(status)).job_class(),
            JobErrorClass::EnrichmentAuth
        );
    }
}

#[tokio::test]
async fn superseded_recipe_finishes_without_a_provider_call_or_retry() {
    let fixture = Fixture::new().await;
    fixture.seed("vault", "source", "A note", PrivacyTier::Standard);
    let old = fixture.config(false, "1");
    old.queue(fixture.storage.as_ref()).unwrap();
    let old_lease = fixture.next().unwrap();
    let current = fixture.config(false, "2");
    current
        .run(&fixture.storage, old_lease.clone())
        .await
        .unwrap();
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 0);
    assert!(fixture.pending().is_empty());
    assert!(
        fixture
            .storage
            .llm_usage_for_job(old_lease.id)
            .unwrap()
            .is_empty()
    );
    assert!(
        !fixture
            .storage
            .complete_job(&old_lease, now().unwrap())
            .unwrap()
    );
    assert!(fixture.next().is_none());
    assert!(
        fixture
            .storage
            .list_dead_letter_jobs(10)
            .unwrap()
            .is_empty()
    );

    current.queue(fixture.storage.as_ref()).unwrap();
    let current_lease = fixture.next().unwrap();
    assert_ne!(current_lease.id, old_lease.id);
    assert_eq!(current_lease.attempt, 1);
    current.run(&fixture.storage, current_lease).await.unwrap();
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn assertion_generation_checks_vocabulary_dates_and_quote_occurrences() {
    let fixture = Fixture::new().await;
    let note = VmemEnrichmentInput {
        recipe: "fixture".into(),
        vault: "vault".into(),
        stem: "source".into(),
        sha256: "a".repeat(64),
        body: "Repeated ababa. The project is active.".into(),
        privacy_tier: PrivacyTier::Private,
    };
    let producer = ProposalProducer {
        provider: "fixture".into(),
        model: "fixture".into(),
        version: "1".into(),
        prompt_sha256: "b".repeat(64),
        created_at: "2026-01-02T03:04:05.000Z".into(),
    };
    let generate = |subject: &str, relation: &str, date: Option<&str>, quote: &str| {
        draft(
            fixture.storage.as_ref(),
            &note,
            &producer,
            GeneratedArtifact::Assertion {
                subject: subject.into(),
                relation: relation.into(),
                value: "active".into(),
                valid_from: date.map(str::to_owned),
                evidence_quote: quote.into(),
            },
        )
        .unwrap()
    };
    let valid_quote = "The project is active.";
    for date in [None, Some("2026"), Some("2026-01"), Some("2024-02-29")] {
        assert!(generate("s:project", "status", date, valid_quote).is_some());
    }
    for (subject, relation, date, quote) in [
        ("project", "status", Some("2026"), valid_quote),
        ("s:project", "Bad-Relation", Some("2026"), valid_quote),
        ("s:project", "status", Some("2026-02-29"), valid_quote),
        ("s:project", "status", Some("0000"), valid_quote),
        ("s:project", "status", Some("2026-1"), valid_quote),
        ("s:project", "status", None, "aba"),
        ("s:project", "status", None, "Nonexistent"),
        ("s:project", "status", None, ""),
    ] {
        assert!(generate(subject, relation, date, quote).is_none());
    }
}

#[tokio::test]
async fn batch_pair_fences_privacy_ledger_provenance_and_spend() {
    use axum::http::StatusCode;
    use std::sync::atomic::AtomicU16;

    let fixture = Fixture::new().await;
    let primary_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary_endpoint = format!("http://{}/v1", primary_listener.local_addr().unwrap());
    let status = Arc::new(AtomicU16::new(503));
    let primary = Router::new().route(
        "/v1/chat/completions",
        post({
            let status = Arc::clone(&status);
            move || async move { StatusCode::from_u16(status.load(Ordering::Relaxed)).unwrap() }
        }),
    );
    let primary_task =
        tokio::spawn(async move { axum::serve(primary_listener, primary).await.unwrap() });
    let path = fixture.dir.path().join("config.json");
    let mut config = json!({
        "activeVmemEnrichment": "local",
        "batchProvider": "batch",
        "llmProviders": {
            "local": {"endpoint":primary_endpoint,"model":"local-request","version":"1",
                      "onPrem":true,"allowGatewayFallback":false,"acceptedResponseModels":["local-served"]},
            "batch": {"endpoint":fixture.endpoint,"model":"batch-request","version":"batch-1",
                      "onPrem":false,"acceptedResponseModels":["served-model"]}
        }
    });
    let write = |config: &Value| std::fs::write(&path, config.to_string()).unwrap();
    write(&config);
    assert!(matches!(
        VmemEnricher::load(fixture.dir.path()),
        Err(ProviderError::Config(_))
    ));
    config["llmProviders"]["batch"]["monthlyTokenCap"] = json!(13);
    config["llmProviders"]["local"]["onPrem"] = json!(false);
    write(&config);
    assert!(matches!(
        VmemEnricher::load(fixture.dir.path()),
        Err(ProviderError::Config(_))
    ));
    config["llmProviders"]["local"]["onPrem"] = json!(true);
    write(&config);
    let worker = VmemEnricher::load(fixture.dir.path()).unwrap().unwrap();
    *fixture.outputs.lock().unwrap() = json!([artifact(
        json!({"kind":"summary","text":"A reviewable summary."})
    )]);

    for (stem, tier) in [
        ("pii", PrivacyTier::Pii),
        ("private", PrivacyTier::Private),
        ("throttled", PrivacyTier::Standard),
    ] {
        if stem == "throttled" {
            status.store(429, Ordering::Relaxed);
        }
        fixture.seed("vault", stem, stem, tier);
        worker.queue(fixture.storage.as_ref()).unwrap();
        let job = fixture.next().unwrap();
        let error = worker.run(&fixture.storage, job.clone()).await.unwrap_err();
        assert_eq!(error.job_class(), JobErrorClass::Transient);
        let attempts = fixture.storage.llm_usage_for_job(job.id).unwrap();
        assert_eq!(attempts.len(), 1);
        assert_eq!(attempts[0].provider, "local");
        assert_eq!(attempts[0].status, LlmUsageStatus::ProviderError);
        fixture
            .storage
            .finish_vmem_enrichment(&job, &[], now().unwrap())
            .unwrap();
        assert_eq!(fixture.requests.load(Ordering::Relaxed), 0);
    }
    status.store(503, Ordering::Relaxed);
    fixture.seed("vault", "source", "Standard source.", PrivacyTier::Standard);
    worker.queue(fixture.storage.as_ref()).unwrap();
    let job = fixture.next().unwrap();
    worker.run(&fixture.storage, job.clone()).await.unwrap();
    let rows = fixture.storage.llm_usage_for_job(job.id).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row.provider.as_str())
            .collect::<Vec<_>>(),
        ["local", "batch"]
    );
    assert_eq!(rows[1].status, LlmUsageStatus::Generated);
    assert_eq!(rows[1].prompt_tokens, Some(9));
    assert_eq!(rows[1].completion_tokens, Some(4));
    let pending = fixture.pending();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].draft.producer.provider, "batch");
    assert_eq!(pending[0].draft.producer.version, "batch-1");
    assert_eq!(pending[0].draft.producer.model, "served-model");

    fixture.seed(
        "vault",
        "after-cap",
        "Another standard source.",
        PrivacyTier::Standard,
    );
    worker.queue(fixture.storage.as_ref()).unwrap();
    let job = fixture.next().unwrap();
    assert!(worker.run(&fixture.storage, job.clone()).await.is_err());
    let rows = fixture.storage.llm_usage_for_job(job.id).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].provider, "local");
    assert_eq!(fixture.requests.load(Ordering::Relaxed), 1);
    assert_eq!(
        crate::enrichment::batch_status(
            fixture.dir.path(),
            fixture.storage.as_ref(),
            now().unwrap()
        )
        .unwrap(),
        json!({"state":"stopped","provider":"batch","usedTokens":13,"cap":13})
    );
    primary_task.abort();
}

#[tokio::test(start_paused = true)]
async fn permanently_timing_out_provider_stops_at_the_total_attempt_ceiling() {
    let fixture = Fixture::new().await;
    fixture.seed("vault", "slow", "A note", PrivacyTier::Standard);
    fixture.stall.store(true, Ordering::Relaxed);
    std::fs::write(fixture.dir.path().join("config.json"), json!({
        "activeVmemEnrichment":"fixture",
        "llmProviders":{"fixture":{
            "endpoint":fixture.endpoint, "model":"requested-model", "version":"1",
            "onPrem":false,"allowGatewayFallback":false,"acceptedResponseModels":["served-model"],
            "timeoutSeconds":1
        }}
    }).to_string()).unwrap();
    let worker = VmemEnricher::load(fixture.dir.path()).unwrap().unwrap();
    let mut clock = now().unwrap();
    let mut attempts = 0;
    for round in 0..(asrv_storage::MAX_TOTAL_ATTEMPTS * 2) {
        clock += 10_000;
        fixture
            .storage
            .queue_vmem_enrichment(
                &VmemEnrichmentRecipe {
                    fingerprint: &worker.recipe,
                },
                clock,
            )
            .unwrap();
        while let Some(lease) = fixture
            .storage
            .lease_next_job(clock, Duration::from_secs(45))
            .unwrap()
        {
            attempts += 1;
            // Every attempt takes the real provider path and hits its 1 s timeout.
            let error = worker
                .run(&fixture.storage, lease.clone())
                .await
                .unwrap_err();
            let class = error.job_class();
            assert_eq!(class, JobErrorClass::Transient, "round {round}");
            fixture.storage.fail_job(&lease, clock, class).unwrap();
            clock += 10_000;
        }
    }
    assert_eq!(attempts, asrv_storage::MAX_TOTAL_ATTEMPTS);
    assert_eq!(fixture.storage.list_dead_letter_jobs(10).unwrap().len(), 1);
    assert_eq!(fixture.storage.stats().unwrap().jobs.retry_exhausted, 1);
}

/// Drives the single queued job through every attempt its budget allows; `reply` picks each
/// attempt's provider output. Returns the attempts that ran.
async fn run_attempts(
    fixture: &Fixture,
    worker: &VmemEnricher,
    reply: impl Fn(u32) -> Value,
) -> u32 {
    let mut clock = now().unwrap();
    let mut ran = 0;
    while let Some(lease) = fixture
        .storage
        .lease_next_job(clock, Duration::from_secs(45))
        .unwrap()
    {
        ran += 1;
        assert_eq!(lease.attempt, ran);
        *fixture.outputs.lock().unwrap() = reply(lease.attempt);
        if let Err(error) = worker.run(&fixture.storage, lease.clone()).await {
            assert_eq!(error.job_class(), JobErrorClass::EnrichmentResponse);
            assert!(
                fixture
                    .storage
                    .fail_job(&lease, clock, error.job_class())
                    .unwrap()
            );
        }
        // Past fail_job's backoff, short of the dead-letter cooldown.
        clock += 1 << 8;
    }
    ran
}

// An infer_link artifact with a field name GeneratedArtifact rejects.
fn misnamed_link() -> Value {
    json!([artifact(
        json!({"kind":"infer_link","targetNoteStem":"target","rationale":"r"})
    )])
}

#[tokio::test]
async fn invalid_replies_retry_within_the_attempt_budget_until_one_validates() {
    let fixture = Fixture::new().await;
    fixture.seed("vault", "source", "A note.", PrivacyTier::Standard);
    let worker = fixture.config(true, "1");
    worker.queue(fixture.storage.as_ref()).unwrap();
    let ran = run_attempts(&fixture, &worker, |attempt| match attempt {
        1 | 2 => misnamed_link(),
        _ => json!([artifact(json!({"kind":"summary","text":"A short note."}))]),
    })
    .await;
    assert_eq!(ran, 3);
    assert!(
        fixture
            .storage
            .list_dead_letter_jobs(10)
            .unwrap()
            .is_empty()
    );
    assert_eq!(fixture.pending().len(), 1);
}

#[tokio::test]
async fn persistently_invalid_replies_dead_letter_as_retry_exhausted() {
    let fixture = Fixture::new().await;
    fixture.seed("vault", "source", "A note.", PrivacyTier::Standard);
    let worker = fixture.config(true, "1");
    worker.queue(fixture.storage.as_ref()).unwrap();
    let ran = run_attempts(&fixture, &worker, |_| misnamed_link()).await;
    let [dead] = fixture
        .storage
        .list_dead_letter_jobs(10)
        .unwrap()
        .try_into()
        .unwrap();
    assert_eq!(ran, dead.attempts);
    assert_eq!(dead.attempts, 3, "initial max_attempts");
    assert_eq!(dead.error, JobErrorClass::EnrichmentResponse);
    assert_eq!(dead.reason(), asrv_storage::RETRY_EXHAUSTED);
    assert!(fixture.pending().is_empty());
}

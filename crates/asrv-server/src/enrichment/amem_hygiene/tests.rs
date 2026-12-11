use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

use asrv_storage::{
    EmbeddingNamespace, EmbeddingOutcome, EmbeddingResult, EmbeddingStage, IndexItem, ItemKey,
    ItemScope, LlmUsageStatus, PrivacyTier, ProposalQuery, ProposalStatus, SearchFilter,
    SqliteStorageBackend,
};
use axum::{Json, Router, routing::post};

use super::*;

const FIRST: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const SECOND: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const FIRST_TIME: &str = "2025-01-02T03:04:05Z";
const SECOND_TIME: &str = "2026-01-02T03:04:05Z";

struct Fixture {
    dir: tempfile::TempDir,
    storage: Arc<dyn StorageBackend>,
    calls: Arc<AtomicUsize>,
    server: tokio::task::JoinHandle<()>,
    endpoint: String,
}

impl Fixture {
    async fn new() -> Self {
        Self::responding_with("contradicts").await
    }

    async fn responding_with(kind: &'static str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&calls);
        let app = Router::new().route("/v1/chat/completions", post(move || {
            count.fetch_add(1, Ordering::Relaxed);
            async move {
                let content = json!({"items":[{"artifact":{"kind":kind,"text":"Fixture synthesis"},
                    "sourceRefs":[FIRST,SECOND]}]}).to_string();
                Json(json!({"model":"fixture-served","choices":[{"finish_reason":"stop","message":{"content":content}}]}))
            }
        }));
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        Self {
            dir,
            storage,
            calls,
            server,
            endpoint,
        }
    }

    fn config(&self, on_prem: bool, model: &str) {
        std::fs::write(self.dir.path().join("config.json"), json!({
            "activeAmemHygiene":"fixture",
            "llmProviders":{"fixture":{
                "endpoint":self.endpoint, "model":model, "version":"1",
                "onPrem":on_prem, "allowGatewayFallback":false, "acceptedResponseModels":["fixture-served"]
            }}
        }).to_string()).unwrap();
    }

    fn seed(
        &self,
        project: &str,
        id: &str,
        at: Option<&str>,
        tier: PrivacyTier,
    ) -> asrv_storage::IngestReport {
        let key = ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: id.into(),
        };
        let body = format!("Fixture evidence for {id}");
        let sha = format!("{:x}", Sha256::digest(body.as_bytes()));
        self.storage
            .ingest_amem_with_times(
                &[IndexItem {
                    key: &key,
                    machine_id: "machine",
                    session_id: Some("session"),
                    content_sha256: &sha,
                    body: &body,
                    privacy_tier: tier,
                }],
                at.as_slice(),
                now().unwrap(),
            )
            .unwrap()
    }

    fn embed(&self) {
        let ns = EmbeddingNamespace {
            model: "fixture-embed",
            version: "1",
            dimensions: 2,
        };
        let stage = EmbeddingStage::new("fixture".into(), &ns, true);
        let now = now().unwrap();
        self.storage.stage_embedding(&stage, now).unwrap();
        let lease = self
            .storage
            .lease_next_job(now, Duration::from_secs(45))
            .unwrap()
            .unwrap();
        let candidates = self.storage.embedding_candidates(&stage, 50).unwrap();
        let results = candidates
            .iter()
            .map(|item| EmbeddingResult {
                item,
                outcome: EmbeddingOutcome::Written {
                    values: &[1.0, 0.0],
                    upstream_model: "fixture-embed",
                },
            })
            .collect::<Vec<_>>();
        self.storage
            .finish_embedding_batch(&lease, &ns, &results, now)
            .unwrap();
        self.storage.switch_embedding(&stage.namespace_id).unwrap();
    }

    fn next(&self) -> Option<JobLease> {
        self.storage
            .lease_configured_job(now().unwrap(), Duration::from_secs(45), false, true)
            .unwrap()
    }

    fn pending(&self) -> Vec<asrv_storage::Proposal> {
        self.storage
            .list_proposals(&ProposalQuery {
                target: ProposalTarget::Amem,
                scope: "fixture".into(),
                status: ProposalStatus::Pending,
                after_id: 0,
                limit: 20,
            })
            .unwrap()
            .items
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.server.abort();
    }
}

#[tokio::test]
async fn contradicts_preserves_both_entries_hashes_and_authored_times() {
    let fixture = Fixture::new().await;
    fixture.config(true, "fixture-model");
    let worker = AmemHygiene::load(fixture.dir.path()).unwrap().unwrap();
    fixture.seed("fixture", FIRST, None, PrivacyTier::Standard);
    fixture.seed("fixture", SECOND, Some(SECOND_TIME), PrivacyTier::Private);
    fixture.seed(
        "other-project",
        "cccccccccccccccccccccccccccccccc",
        Some(SECOND_TIME),
        PrivacyTier::Standard,
    );
    fixture.embed();

    let scan = worker.scan(fixture.storage.as_ref(), 0).unwrap();
    assert_eq!(scan.skipped_missing_time, 1);
    assert!(fixture.next().is_none());
    let replay = fixture.seed("fixture", FIRST, Some(FIRST_TIME), PrivacyTier::Standard);
    assert_eq!(replay.deduped, 1);
    assert_eq!(replay.queued_embeddings, 0);
    assert_eq!(
        fixture
            .seed("fixture", FIRST, Some(SECOND_TIME), PrivacyTier::Standard)
            .deduped,
        1
    );
    worker.scan(fixture.storage.as_ref(), 0).unwrap();
    let lease = fixture.next().unwrap();
    let pair = fixture
        .storage
        .amem_hygiene_input(&lease, now().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(pair.entries[0].authored_at, FIRST_TIME);
    let search = || {
        fixture
            .storage
            .lexical_search(
                "evidence",
                SearchFilter {
                    scope: Some(ItemScope::Amem),
                    project_id: Some("fixture"),
                    vault_id: None,
                },
                20,
            )
            .unwrap()
            .into_iter()
            .map(|hit| (hit.key.item_id, hit.content_sha256))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let before = search();
    assert_eq!(before.len(), 2);
    worker.run(&fixture.storage, lease).await.unwrap();
    assert_eq!(fixture.calls.load(Ordering::Relaxed), 1);
    assert_eq!(search(), before);
    let pending = fixture.pending();
    let [proposal] = pending.as_slice() else {
        panic!("expected one contradiction");
    };
    assert_eq!(proposal.draft.kind, ProposalKind::Contradicts);
    assert_eq!(
        proposal.draft.privacy_tier,
        Some(asrv_storage::ProposalPrivacyTier::Private)
    );
    assert_eq!(proposal.draft.producer.model, "fixture-served");
    assert_eq!(
        proposal.draft.payload["entries"],
        json!([
            {"entryId":FIRST,"at":FIRST_TIME},{"entryId":SECOND,"at":SECOND_TIME}
        ])
    );
    for source in &proposal.draft.source_refs {
        assert_eq!(source.sha256, before[&source.id]);
    }
    worker.scan(fixture.storage.as_ref(), 0).unwrap();
    assert!(fixture.next().is_none());
}

#[tokio::test]
async fn private_and_pii_pairs_abstain_before_off_prem_dispatch() {
    for tier in [PrivacyTier::Private, PrivacyTier::Pii] {
        let fixture = Fixture::new().await;
        fixture.config(false, "fixture-model");
        let worker = AmemHygiene::load(fixture.dir.path()).unwrap().unwrap();
        fixture.seed("fixture", FIRST, Some(FIRST_TIME), PrivacyTier::Standard);
        fixture.seed("fixture", SECOND, Some(SECOND_TIME), tier);
        fixture.embed();
        worker.scan(fixture.storage.as_ref(), 0).unwrap();
        let lease = fixture.next().unwrap();
        worker.run(&fixture.storage, lease.clone()).await.unwrap();
        assert_eq!(fixture.calls.load(Ordering::Relaxed), 0);
        assert!(fixture.pending().is_empty());
        let usage = fixture.storage.llm_usage_for_job(lease.id).unwrap();
        assert_eq!(usage[0].status, LlmUsageStatus::OffPrem);
        fixture.config(true, "moving-latest");
        assert!(AmemHygiene::load(fixture.dir.path()).is_err());
    }
}

#[tokio::test]
async fn tightening_a_pair_after_queueing_invalidates_the_leased_input() {
    let fixture = Fixture::new().await;
    fixture.config(false, "fixture-model");
    let worker = AmemHygiene::load(fixture.dir.path()).unwrap().unwrap();
    fixture.seed("fixture", FIRST, Some(FIRST_TIME), PrivacyTier::Standard);
    fixture.seed("fixture", SECOND, Some(SECOND_TIME), PrivacyTier::Standard);
    fixture.embed();
    worker.scan(fixture.storage.as_ref(), 0).unwrap();
    let lease = fixture.next().unwrap();
    fixture.seed("fixture", SECOND, Some(SECOND_TIME), PrivacyTier::Private);
    worker.run(&fixture.storage, lease).await.unwrap();
    assert_eq!(fixture.calls.load(Ordering::Relaxed), 0);
    assert!(fixture.pending().is_empty());
}

#[tokio::test]
async fn consolidate_and_supersedes_bind_both_hashes() {
    for (artifact, kind) in [
        ("consolidate", ProposalKind::Consolidate),
        ("supersedes", ProposalKind::Supersedes),
    ] {
        let fixture = Fixture::responding_with(artifact).await;
        fixture.config(true, "fixture-model");
        let worker = AmemHygiene::load(fixture.dir.path()).unwrap().unwrap();
        // IDs are in the opposite order from authored time.
        fixture.seed("fixture", FIRST, Some(SECOND_TIME), PrivacyTier::Standard);
        fixture.seed("fixture", SECOND, Some(FIRST_TIME), PrivacyTier::Standard);
        fixture.embed();
        worker.scan(fixture.storage.as_ref(), 0).unwrap();
        let lease = fixture.next().unwrap();
        worker.run(&fixture.storage, lease).await.unwrap();
        let pending = fixture.pending();
        let [proposal] = pending.as_slice() else {
            panic!("expected one proposal");
        };
        assert_eq!(proposal.draft.kind, kind);
        assert_eq!(proposal.draft.source_refs.len(), 2);
        for (source, id) in proposal.draft.source_refs.iter().zip([FIRST, SECOND]) {
            assert_eq!(source.id, id);
            assert_eq!(
                source.sha256,
                format!("{:x}", Sha256::digest(format!("Fixture evidence for {id}")))
            );
        }
        if kind == ProposalKind::Supersedes {
            assert_eq!(proposal.draft.payload["olderEntryId"], SECOND);
            assert_eq!(proposal.draft.payload["newerEntryId"], FIRST);
            assert_eq!(proposal.draft.entry_id.as_deref(), Some(SECOND));
        }
    }
}

#[tokio::test]
async fn only_retryable_dead_letters_reuse_the_same_pair_job_after_cooldown() {
    use asrv_storage::JobErrorClass;

    for (class, attempts, retried) in [
        (JobErrorClass::EnrichmentAuth, 1, true),
        (JobErrorClass::Transient, 3, true),
        // Sampling-dependent: spends the attempt budget, then stays dead for the pair.
        (JobErrorClass::EnrichmentResponse, 3, false),
        (JobErrorClass::EnrichmentInput, 1, false),
        (JobErrorClass::ProviderModelMismatch, 1, false),
    ] {
        let fixture = Fixture::new().await;
        fixture.config(true, "fixture-model");
        let worker = AmemHygiene::load(fixture.dir.path()).unwrap().unwrap();
        fixture.seed("fixture", FIRST, Some(FIRST_TIME), PrivacyTier::Standard);
        fixture.seed("fixture", SECOND, Some(SECOND_TIME), PrivacyTier::Standard);
        fixture.embed();
        let mut at = now().unwrap();
        let lease_at = |at| {
            fixture
                .storage
                .lease_configured_job(at, Duration::from_secs(45), false, true)
                .unwrap()
        };
        fixture
            .storage
            .scan_amem_hygiene(&worker.recipe, 0, at)
            .unwrap();
        let first = lease_at(at).unwrap();
        let mut lease = first.clone();
        for attempt in 1..=attempts {
            if attempt > 1 {
                lease = lease_at(at).unwrap();
            }
            assert_eq!(lease.id, first.id);
            assert_eq!(lease.attempt, attempt);
            assert!(fixture.storage.fail_job(&lease, at, class).unwrap());
            at += 1_i64 << attempt;
        }
        assert_eq!(fixture.storage.list_dead_letter_jobs(10).unwrap().len(), 1);
        fixture
            .storage
            .scan_amem_hygiene(&worker.recipe, 0, at + 299)
            .unwrap();
        assert!(lease_at(at + 299).is_none());
        fixture
            .storage
            .scan_amem_hygiene(&worker.recipe, 0, at + 300)
            .unwrap();
        if retried {
            let next = lease_at(at + 300).unwrap();
            assert_eq!(next.id, first.id);
            assert_eq!(next.attempt, attempts + 1);
            assert!(!fixture.storage.complete_job(&lease, at + 300).unwrap());
        } else {
            assert!(lease_at(at + 300).is_none());
        }
    }
}

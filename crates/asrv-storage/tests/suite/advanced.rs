use std::time::Duration;

use asrv_storage::{
    AmemReconcile, EMBED_BATCH, IndexItem, ItemKey, ItemScope, JobErrorClass, JobLease, NewJob,
    PrivacyTier, ReconcileConflict, SearchFilter, StorageBackend, VMEM_ENRICH,
    VmemEnrichmentRecipe,
};
use tempfile::tempdir;

use crate::Factory;

const LEASE: Duration = Duration::from_secs(30);

fn seed(storage: &dyn StorageBackend, stem: &str) {
    storage
        .upsert_items(&[IndexItem {
            key: &ItemKey {
                scope: ItemScope::Vmem,
                scope_id: "vault".into(),
                item_id: stem.into(),
            },
            machine_id: "fixture",
            session_id: None,
            content_sha256: &"a".repeat(64),
            body: "fixture",
            privacy_tier: PrivacyTier::Standard,
        }])
        .unwrap();
}

pub fn dead_revision_reuses_the_job_and_preserves_the_lease_fence(factory: Factory) {
    let dir = tempfile::tempdir().unwrap();
    let storage = factory(&dir);
    let recipe = VmemEnrichmentRecipe {
        fingerprint: "fixture",
    };
    seed(storage.as_ref(), "source");
    storage.queue_vmem_enrichment(&recipe, 100).unwrap();
    let mut previous: Option<JobLease> = None;
    for (attempt, time) in [(1, 100), (2, 102), (3, 106)] {
        let lease = storage.lease_next_job(time, LEASE).unwrap().unwrap();
        assert_eq!(lease.attempt, attempt);
        if let Some(previous) = &previous {
            assert_eq!(lease.id, previous.id);
        }
        previous = Some(lease.clone());
        assert!(
            storage
                .fail_job(&lease, time, JobErrorClass::Transient)
                .unwrap()
        );
    }
    assert_eq!(storage.list_dead_letter_jobs(10).unwrap().len(), 1);
    let ready_at = 114 + 300;
    storage
        .queue_vmem_enrichment(&recipe, ready_at - 1)
        .unwrap();
    assert!(
        storage
            .lease_next_job(ready_at - 1, LEASE)
            .unwrap()
            .is_none()
    );
    seed(storage.as_ref(), "never-attempted");
    storage.queue_vmem_enrichment(&recipe, ready_at).unwrap();
    let fresh = storage.lease_next_job(ready_at, LEASE).unwrap().unwrap();
    assert_eq!(fresh.attempt, 1);
    assert_eq!(
        storage
            .vmem_enrichment_input(&fresh, ready_at)
            .unwrap()
            .unwrap()
            .stem,
        "never-attempted"
    );
    storage
        .finish_vmem_enrichment(&fresh, &[], ready_at)
        .unwrap();
    let retry = storage.lease_next_job(ready_at, LEASE).unwrap().unwrap();
    let previous = previous.unwrap();
    assert_eq!(retry.id, previous.id);
    assert_eq!(retry.attempt, 4);
    assert!(!storage.complete_job(&previous, ready_at).unwrap());
    assert_eq!(
        storage
            .vmem_enrichment_input(&retry, ready_at)
            .unwrap()
            .unwrap()
            .stem,
        "source"
    );
    assert!(storage.list_dead_letter_jobs(10).unwrap().is_empty());
}

pub fn worker_skips_enrichment_without_a_provider_and_prefers_later_embedding_jobs(
    factory: Factory,
) {
    let dir = tempfile::tempdir().unwrap();
    let storage = factory(&dir);
    let recipe = VmemEnrichmentRecipe {
        fingerprint: "fixture",
    };
    seed(storage.as_ref(), "first");
    storage.queue_vmem_enrichment(&recipe, 100).unwrap();
    seed(storage.as_ref(), "second");
    storage.queue_vmem_enrichment(&recipe, 101).unwrap();
    assert_eq!(storage.stats().unwrap().jobs.queued, 1);

    for time in 101..105 {
        assert!(
            storage
                .lease_worker_job(time, LEASE, false)
                .unwrap()
                .is_none()
        );
    }
    let embedding_id = storage
        .enqueue_job(
            NewJob {
                dedupe_key: "embedding",
                kind: EMBED_BATCH,
                max_attempts: 3,
            },
            105,
        )
        .unwrap();
    let embedding = storage.lease_worker_job(105, LEASE, true).unwrap().unwrap();
    assert_eq!(embedding.id, embedding_id);
    assert!(storage.complete_job(&embedding, 105).unwrap());

    let enrichment = storage.lease_worker_job(106, LEASE, true).unwrap().unwrap();
    assert_eq!(enrichment.kind, VMEM_ENRICH);
    assert_eq!(enrichment.attempt, 1);
    storage
        .finish_vmem_enrichment(&enrichment, &[], 106)
        .unwrap();
    storage.queue_vmem_enrichment(&recipe, 107).unwrap();
    assert_eq!(storage.stats().unwrap().jobs.queued, 1);
}

fn ingest(storage: &dyn StorageBackend, project: &str, id: &str, machine: &str) {
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: project.into(),
        item_id: id.into(),
    };
    storage
        .ingest_amem(
            &[IndexItem {
                key: &key,
                machine_id: machine,
                session_id: Some("session"),
                content_sha256: &"a".repeat(64),
                body: "searchable",
                privacy_tier: PrivacyTier::Private,
            }],
            100,
        )
        .unwrap();
}

pub fn amem_reconciliation_fences_stale_manifests_and_only_withdraws_the_selected_slice(
    factory: Factory,
) {
    let dir = tempfile::tempdir().unwrap();
    let storage = factory(&dir);
    ingest(storage.as_ref(), "project", "old", "local");
    ingest(storage.as_ref(), "project", "retain", "local");
    ingest(storage.as_ref(), "project", "screened", "local");
    ingest(storage.as_ref(), "project", "other-machine", "remote");
    ingest(storage.as_ref(), "other", "other-project", "local");
    let scope = asrv_storage::LineageScope::parse("project:project").unwrap();
    let node = |reference: &str| asrv_storage::LineageNode {
        reference: reference.into(),
        scope: scope.clone(),
    };
    for id in ["mem:old", "mem:screened", "mem:retain"] {
        storage
            .upsert_lineage_edge(&asrv_storage::LineageEdge {
                from: node("review:fixture"),
                to: node(id),
            })
            .unwrap();
    }
    let stale = storage.begin_amem_reconcile("local", "project").unwrap();
    let barrier = storage.begin_amem_reconcile("local", "project").unwrap();
    ingest(storage.as_ref(), "project", "newer-upload", "local");
    let mut manifest = AmemReconcile {
        machine_id: "local".into(),
        project_id: "project".into(),
        barrier: stale,
        entry_ids: vec!["retain".into()],
        screened_entry_ids: vec![
            "screened".into(),
            "other-machine".into(),
            "other-project".into(),
        ],
    };
    assert!(
        storage
            .reconcile_amem(&manifest)
            .unwrap_err()
            .is::<ReconcileConflict>()
    );
    manifest.barrier = barrier;
    assert_eq!(storage.reconcile_amem(&manifest).unwrap(), 2);
    assert_eq!(storage.reconcile_amem(&manifest).unwrap(), 0);
    let asrv_storage::LineageLookup::Found(graph) =
        storage.lineage("review:fixture", &[], &[]).unwrap()
    else {
        panic!("review node missing");
    };
    assert_eq!(graph.nodes, [node("review:fixture"), node("mem:retain")]);
    assert_eq!(graph.edges.len(), 1);
    for id in ["mem:old", "mem:screened"] {
        assert!(matches!(
            storage.lineage(id, &[], &[]).unwrap(),
            asrv_storage::LineageLookup::Missing
        ));
    }
    let filter = SearchFilter::default();
    let remaining = storage.lexical_search("searchable", filter, 10).unwrap();
    assert!(
        !remaining
            .iter()
            .any(|hit| matches!(hit.key.item_id.as_str(), "old" | "screened"))
    );
    ingest(storage.as_ref(), "project", "screened", "local");
    ingest(storage.as_ref(), "project", "old", "local");
    let mut ids: Vec<_> = storage
        .lexical_search("searchable", SearchFilter::default(), 10)
        .unwrap()
        .into_iter()
        .map(|hit| hit.key.item_id)
        .collect();
    ids.sort();
    assert_eq!(
        ids,
        [
            "newer-upload",
            "other-machine",
            "other-project",
            "retain",
            "screened"
        ]
    );
}

pub fn proposals_commit_only_for_current_sources(factory: Factory) {
    use asrv_storage::{
        NewProposal, ProposalAck, ProposalKind, ProposalProducer, ProposalQuery, ProposalSourceRef,
        ProposalStatus, ProposalTarget,
    };
    use serde_json::json;

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "source".into(),
    };
    let sha = "a".repeat(64);
    let next_sha = "b".repeat(64);
    super::core::seed_vmem(storage.as_ref(), &key, &sha, "source");
    let recipe = VmemEnrichmentRecipe {
        fingerprint: "fixture",
    };
    storage.queue_vmem_enrichment(&recipe, 100).unwrap();
    let lease = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert_eq!(
        storage
            .vmem_enrichment_input(&lease, 100)
            .unwrap()
            .unwrap()
            .stem,
        "source"
    );
    let draft = |sha: &str| NewProposal {
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        kind: ProposalKind::Summary,
        producer: ProposalProducer {
            provider: "fixture".into(),
            model: "model-1".into(),
            version: "1".into(),
            prompt_sha256: "e".repeat(64),
            created_at: "2026-12-06T00:00:00Z".into(),
        },
        source_refs: vec![ProposalSourceRef {
            kind: ProposalTarget::Vmem,
            id: "source".into(),
            sha256: sha.into(),
        }],
        expected_sha: Some(sha.into()),
        entry_id: None,
        payload: json!({"text":"summary"}),
        uncertainty: None,
        competing_interpretations: vec![],
    };
    let query = || ProposalQuery {
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        status: ProposalStatus::Pending,
        after_id: 0,
        limit: 10,
    };
    super::core::seed_vmem(storage.as_ref(), &key, &next_sha, "updated source");
    storage
        .finish_vmem_enrichment(&lease, &[draft(&sha)], 101)
        .unwrap();
    assert!(storage.list_proposals(&query()).unwrap().items.is_empty());
    storage.queue_vmem_enrichment(&recipe, 102).unwrap();
    let current = storage.lease_next_job(102, LEASE).unwrap().unwrap();
    storage
        .finish_vmem_enrichment(&current, &[draft(&next_sha)], 102)
        .unwrap();
    let page = storage.list_proposals(&query()).unwrap();
    let [proposal] = page.items.as_slice() else {
        panic!("expected one proposal");
    };
    assert_eq!(proposal.draft.source_refs[0].sha256, next_sha);
    assert_eq!(proposal.draft.producer.model, "model-1");
    assert_eq!(
        storage.vmem_current_hash("vault", "source").unwrap(),
        Some(next_sha)
    );
    let ack = storage
        .ack_proposal(
            proposal.id,
            &ProposalAck {
                status: ProposalStatus::Rejected,
                local_receipt_id: Some("receipt".into()),
            },
        )
        .unwrap();
    assert_eq!(ack.status, ProposalStatus::Rejected);
    assert_eq!(ack.local_receipt_id.as_deref(), Some("receipt"));
}

pub fn rescreen_and_delete_remove_current_rows(factory: Factory) {
    use asrv_index::ScreenPolicy;
    use asrv_storage::{IndexDelete, ProposalTarget};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = |stem: &str| ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: stem.into(),
    };
    super::core::seed_vmem(
        storage.as_ref(),
        &key("screen"),
        &"a".repeat(64),
        "fixture excluded",
    );
    super::core::seed_vmem(
        storage.as_ref(),
        &key("delete"),
        &"b".repeat(64),
        "fixture kept",
    );
    let policy = ScreenPolicy::new(&[], &["excluded"]).unwrap();
    let report = storage.rescreen_indexed(&policy).unwrap();
    assert_eq!(report.removed, 1);
    assert_eq!(report.drops.pii, 1);
    assert!(
        storage
            .vmem_current_hash("vault", "screen")
            .unwrap()
            .is_none()
    );
    let request = IndexDelete {
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        item_id: Some("delete".into()),
    };
    assert_eq!(storage.delete_indexed(&request).unwrap(), 1);
    assert!(storage.vmem_hashes("vault").unwrap().is_empty());
    assert!(
        storage
            .lexical_search("fixture", SearchFilter::default(), 10)
            .unwrap()
            .is_empty()
    );
}

pub fn hygiene_requires_times_and_preserves_pair_provenance(factory: Factory) {
    use asrv_storage::EmbeddingNamespace;

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let sha = "a".repeat(64);
    let key = |id: &str| ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: id.into(),
    };
    let left = key(&"a".repeat(32));
    let right = key(&"b".repeat(32));
    let item = |key| IndexItem {
        key,
        machine_id: "fixture",
        session_id: Some("session"),
        content_sha256: &sha,
        body: "fixture evidence",
        privacy_tier: PrivacyTier::Private,
    };
    let first = "2026-01-01T00:00:00Z";
    let second = "2026-01-02T00:00:00Z";
    storage.ingest_amem(&[item(&left)], 99).unwrap();
    storage
        .ingest_amem_with_times(&[item(&right)], &[second], 99)
        .unwrap();
    let namespace = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    super::core::write_active_vectors(storage.as_ref(), &namespace, |_| &[1.0, 0.0]);
    assert_eq!(
        storage
            .scan_amem_hygiene("fixture", 0, 101)
            .unwrap()
            .skipped_missing_time,
        1
    );
    assert_eq!(
        storage
            .ingest_amem_with_times(&[item(&left)], &[first], 101)
            .unwrap()
            .deduped,
        1
    );
    storage.scan_amem_hygiene("fixture", 0, 102).unwrap();
    let lease = storage
        .lease_configured_job(102, LEASE, false, true)
        .unwrap()
        .unwrap();
    let input = storage.amem_hygiene_input(&lease, 102).unwrap().unwrap();
    assert_eq!(input.project, "project");
    for (entry, (key, authored)) in input.entries.iter().zip([(&left, first), (&right, second)]) {
        assert_eq!(entry.id, key.item_id);
        assert_eq!(entry.sha, sha);
        assert_eq!(entry.authored_at, authored);
        assert_eq!(entry.tier, PrivacyTier::Private);
    }
    storage.finish_amem_hygiene(&lease, &[], 102).unwrap();
    assert!(storage.amem_hygiene_input(&lease, 102).unwrap().is_none());
}

pub fn usage_round_trips_operational_metadata(factory: Factory) {
    use asrv_storage::{LlmTaskClass, LlmUsage, LlmUsageStatus};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let job_id = storage
        .enqueue_job(
            NewJob {
                dedupe_key: "ledger",
                kind: "fixture",
                max_attempts: 1,
            },
            100,
        )
        .unwrap();
    let usage = LlmUsage {
        job_id,
        task_class: LlmTaskClass::DistillSession,
        provider: "fixture".into(),
        model: "model-1".into(),
        prompt_tokens: Some(57),
        completion_tokens: Some(13),
        latency_ms: 29,
        status: LlmUsageStatus::Generated,
    };
    storage.record_llm_usage(&usage).unwrap();
    let entries = storage.llm_usage_for_job(job_id).unwrap();
    let [entry] = entries.as_slice() else {
        panic!("expected one ledger entry");
    };
    assert_eq!(entry.job_id, job_id);
    assert_eq!(entry.task_class, usage.task_class);
    assert_eq!(entry.provider, usage.provider);
    assert_eq!(entry.model, usage.model);
    assert_eq!(entry.prompt_tokens, usage.prompt_tokens);
    assert_eq!(entry.completion_tokens, usage.completion_tokens);
    assert_eq!(entry.latency_ms, usage.latency_ms);
    assert_eq!(entry.status, usage.status);
}

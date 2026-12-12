use std::time::Duration;

use asrv_storage::{
    AmemNote, AmemReconcile, EMBED_BATCH, IndexItem, ItemKey, ItemScope, JobErrorClass, JobLease,
    LineageScope, LlmTaskClass, LlmUsage, LlmUsageStatus, NewJob, NewSkillCandidate,
    NewSkillCandidateJob, PrivacyTier, ProposalTarget, ReconcileConflict, SearchFilter,
    SkillCandidateKind, SkillCandidateProducer, SkillCandidateSource, SkillCandidateSourceKind,
    SkillCandidateStatus, StorageBackend, VMEM_ENRICH, VmemEnrichmentRecipe,
    skill_candidate_group_sha256,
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

fn summary_draft(sha: &str) -> asrv_storage::NewProposal {
    use asrv_storage::{
        NewProposal, ProposalKind, ProposalProducer, ProposalSourceRef, ProposalTarget,
    };
    use serde_json::json;
    NewProposal {
        privacy_tier: None,
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        kind: ProposalKind::Summary,
        producer: ProposalProducer {
            provider: "fixture".into(),
            model: "model-1".into(),
            version: "1".into(),
            prompt_sha256: "e".repeat(64),
            created_at: time::OffsetDateTime::now_utc()
                .format(&time::format_description::well_known::Rfc3339)
                .unwrap(),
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
    }
}

fn pending_vmem(scope: &str) -> asrv_storage::ProposalQuery {
    use asrv_storage::{ProposalQuery, ProposalStatus, ProposalTarget};
    ProposalQuery {
        target: ProposalTarget::Vmem,
        scope: scope.into(),
        status: ProposalStatus::Pending,
        after_id: 0,
        limit: 10,
    }
}

pub fn inserts_proposal_with_binding_and_scope(factory: Factory) {
    use asrv_storage::{ProposalError, ProposalTarget};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "source".into(),
    };
    let sha = "a".repeat(64);
    super::core::seed_vmem(storage.as_ref(), &key, &sha, "source");
    let mut invalid = summary_draft(&sha);
    invalid.expected_sha = Some("b".repeat(64));
    assert!(
        storage
            .insert_proposal(&invalid)
            .unwrap_err()
            .is::<ProposalError>()
    );
    let id = storage.insert_proposal(&summary_draft(&sha)).unwrap();
    let page = storage.list_proposals(&pending_vmem("vault")).unwrap();
    let [proposal] = page.items.as_slice() else {
        panic!("expected one direct proposal");
    };
    assert_eq!(proposal.id, id);
    assert_eq!(proposal.draft.expected_sha.as_deref(), Some(sha.as_str()));
    assert_eq!(proposal.draft.source_refs[0].sha256, sha);
    assert!(
        storage
            .list_proposals(&pending_vmem("other"))
            .unwrap()
            .items
            .is_empty()
    );
    let mut other_target = pending_vmem("vault");
    other_target.target = ProposalTarget::Amem;
    assert!(
        storage
            .list_proposals(&other_target)
            .unwrap()
            .items
            .is_empty()
    );

    let entry = "a".repeat(32);
    ingest(storage.as_ref(), "project", &entry, "local");
    let mut amem = summary_draft(&sha);
    amem.target = ProposalTarget::Amem;
    amem.scope = "project".into();
    amem.kind = asrv_storage::ProposalKind::Contradicts;
    amem.expected_sha = None;
    amem.entry_id = Some(entry.clone());
    amem.source_refs[0].id = entry;
    amem.source_refs[0].kind = ProposalTarget::Amem;
    let legacy = storage.insert_proposal(&amem).unwrap();
    amem.privacy_tier = Some(asrv_storage::ProposalPrivacyTier::Private);
    let current = storage.insert_proposal(&amem).unwrap();
    let page = storage
        .list_proposals(&asrv_storage::ProposalQuery {
            target: ProposalTarget::Amem,
            scope: amem.scope.clone(),
            status: asrv_storage::ProposalStatus::Pending,
            after_id: 0,
            limit: 10,
        })
        .unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|proposal| (proposal.id, proposal.draft.privacy_tier))
            .collect::<Vec<_>>(),
        [(legacy, None), (current, amem.privacy_tier)]
    );
}

pub fn proposals_commit_only_for_current_sources(factory: Factory) {
    use asrv_storage::{ProposalAck, ProposalStatus};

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
    super::core::seed_vmem(storage.as_ref(), &key, &next_sha, "updated source");
    storage
        .finish_vmem_enrichment(&lease, &[summary_draft(&sha)], 101)
        .unwrap();
    assert!(
        storage
            .list_proposals(&pending_vmem("vault"))
            .unwrap()
            .items
            .is_empty()
    );
    storage.queue_vmem_enrichment(&recipe, 102).unwrap();
    let current = storage.lease_next_job(102, LEASE).unwrap().unwrap();
    storage
        .finish_vmem_enrichment(&current, &[summary_draft(&next_sha)], 102)
        .unwrap();
    let page = storage.list_proposals(&pending_vmem("vault")).unwrap();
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
    use asrv_storage::{
        EmbeddingNamespace, ProposalKind, ProposalQuery, ProposalSourceRef, ProposalStatus,
        ProposalTarget,
    };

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
    let mut draft = summary_draft(&sha);
    draft.target = ProposalTarget::Amem;
    draft.scope = "project".into();
    draft.kind = ProposalKind::Contradicts;
    draft.expected_sha = None;
    draft.entry_id = Some(left.item_id.clone());
    draft.source_refs = input
        .entries
        .iter()
        .map(|entry| ProposalSourceRef {
            kind: ProposalTarget::Amem,
            id: entry.id.clone(),
            sha256: entry.sha.clone(),
        })
        .collect();
    storage
        .finish_amem_hygiene(&lease, std::slice::from_ref(&draft), 102)
        .unwrap();
    assert!(storage.amem_hygiene_input(&lease, 102).unwrap().is_none());
    let query = ProposalQuery {
        target: ProposalTarget::Amem,
        scope: "project".into(),
        status: ProposalStatus::Pending,
        after_id: 0,
        limit: 10,
    };
    let before = storage.list_proposals(&query).unwrap().items;
    let [proposal] = before.as_slice() else {
        panic!("expected a committed hygiene proposal");
    };
    assert_eq!(proposal.draft.source_refs, draft.source_refs);

    storage.scan_amem_hygiene("next-recipe", 0, 103).unwrap();
    let stale_lease = storage
        .lease_configured_job(103, LEASE, false, true)
        .unwrap()
        .unwrap();
    let mut tightened = item(&left);
    tightened.privacy_tier = PrivacyTier::Pii;
    storage
        .ingest_amem_with_times(&[tightened], &[first], 104)
        .unwrap();
    storage
        .finish_amem_hygiene(&stale_lease, &[draft], 104)
        .unwrap();
    let after = storage.list_proposals(&query).unwrap().items;
    assert_eq!(
        after.iter().map(|item| item.id).collect::<Vec<_>>(),
        [proposal.id]
    );
}

pub fn skill_mining_inputs_include_fail_and_arev_ledger_rows(factory: Factory) {
    use asrv_storage::{
        AmemNote, ArevIngest, ArevResolution, ArevReview, EmbeddingNamespace, IndexItem, ItemKey,
        ItemScope, PrivacyTier,
    };

    let data = tempdir().unwrap();
    let storage = factory(&data);
    let first_key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "entry-fail".into(),
    };
    let null_key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "entry-null-kind".into(),
    };
    let first_sha = "a".repeat(64);
    let null_sha = "b".repeat(64);
    let items = [
        IndexItem {
            key: &first_key,
            machine_id: "fixture",
            session_id: Some("session"),
            content_sha256: &first_sha,
            body: "failure details",
            privacy_tier: PrivacyTier::Private,
        },
        IndexItem {
            key: &null_key,
            machine_id: "fixture",
            session_id: Some("session"),
            content_sha256: &null_sha,
            body: "legacy details",
            privacy_tier: PrivacyTier::Standard,
        },
    ];
    let notes = [
        AmemNote {
            authored_at: "2026-12-01T00:00:00.000Z",
            kind: Some("fail"),
            task: Some("task-1"),
        },
        AmemNote {
            authored_at: "2026-12-02T00:00:00.000Z",
            kind: None,
            task: None,
        },
    ];
    storage.ingest_amem_notes(&items, &notes, 100).unwrap();
    let namespace = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    super::core::write_active_vectors(storage.as_ref(), &namespace, |_| &[1.0, 0.0]);

    let record = r#"{"schema":"agent-review.ledger-export/v1","projectId":"project","recordId":"record-1","packetId":"packet-1","pr":42,"headSha":"1111111111111111111111111111111111111111","baseSha":null,"mergeBaseSha":null,"verdict":"changes_requested","at":"2026-12-03T00:00:00.000Z","reviewer":{"id":"fixture","modelFamily":"fixture","model":null},"findings":[{"id":"issue:repeat","pass":"privacy","severity":"blocking","disposition":"open","origin":"introduced","path":"src/lib.rs"}]}"#;
    let resolve = r#"{"schema":"agent-review.ledger-export/v1","projectId":"project","finding":"issue:repeat","disposition":"fixed","head":"1111111111111111111111111111111111111111","pr":42,"at":"2026-12-04T00:00:00.000Z"}"#;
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
                    at: "2026-12-03T00:00:00.000Z",
                    content_sha256: &"c".repeat(64),
                    row: record,
                }],
                resolutions: &[ArevResolution {
                    finding_id: "issue:repeat",
                    head_sha: "1111111111111111111111111111111111111111",
                    at: "2026-12-04T00:00:00.000Z",
                    disposition: "fixed",
                    pr: Some(42),
                    content_sha256: &"d".repeat(64),
                    row: resolve,
                }],
                cursor: None,
            },
            101,
        )
        .unwrap();

    let inputs = storage
        .skill_mining_inputs(&["project".into()], &namespace)
        .unwrap();
    assert_eq!(inputs.null_kind_count, 1);
    assert_eq!(inputs.amem_failures.len(), 1);
    assert_eq!(inputs.amem_failures[0].entry_id, "entry-fail");
    assert_eq!(inputs.amem_failures[0].task.as_deref(), Some("task-1"));
    assert_eq!(inputs.amem_failures[0].privacy_tier, PrivacyTier::Private);
    assert_eq!(
        inputs.amem_failures[0].vector.as_deref(),
        Some(&[1.0, 0.0][..])
    );
    assert_eq!(inputs.arev_reviews.len(), 1);
    assert_eq!(inputs.arev_reviews[0].packet_id, "packet-1");
    assert_eq!(inputs.arev_reviews[0].row, record);
    assert_eq!(inputs.arev_resolutions.len(), 1);
    assert_eq!(inputs.arev_resolutions[0].disposition, "fixed");
}

pub fn arev_descriptor_vectors_are_isolated_by_namespace_and_hash(factory: Factory) {
    use asrv_storage::{ArevDescriptorVector, EmbeddingNamespace};

    let data = tempdir().unwrap();
    let storage = factory(&data);
    seed(storage.as_ref(), "descriptor-namespace");
    let first = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    let second = EmbeddingNamespace {
        model: "emb-other",
        version: "2",
        dimensions: 2,
    };
    super::core::write_active_vectors(storage.as_ref(), &first, |_| &[1.0, 0.0]);
    super::core::write_active_vectors(storage.as_ref(), &second, |_| &[0.0, 1.0]);
    let hash = "e".repeat(64);
    storage
        .put_arev_descriptor_vectors(
            &first,
            &[ArevDescriptorVector {
                descriptor_sha256: hash.clone(),
                vector: vec![1.0, 0.0],
            }],
        )
        .unwrap();
    storage
        .put_arev_descriptor_vectors(
            &second,
            &[ArevDescriptorVector {
                descriptor_sha256: hash.clone(),
                vector: vec![0.0, 1.0],
            }],
        )
        .unwrap();
    let hashes = [hash];
    assert_eq!(
        storage.arev_descriptor_vectors(&first, &hashes).unwrap()[0].vector,
        [1.0, 0.0]
    );
    assert_eq!(
        storage.arev_descriptor_vectors(&second, &hashes).unwrap()[0].vector,
        [0.0, 1.0]
    );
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
        recorded_at: Some(105),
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
    assert_eq!(entry.recorded_at, usage.recorded_at);

    let december = 1_796_083_200; // 2026-12-01T00:00:00Z
    let january = 1_798_761_600; // 2027-01-01T00:00:00Z
    for (provider, recorded_at, prompt_tokens, completion_tokens) in [
        ("batch", Some(december - 1), Some(11), Some(2)),
        ("batch", Some(december), Some(3), Some(2)),
        ("batch", Some(january - 1), None, Some(7)),
        ("batch", Some(january), Some(17), None),
        ("batch", None, Some(1000), Some(1000)),
        ("local", Some(december), Some(333), Some(333)),
    ] {
        storage
            .record_llm_usage(&LlmUsage {
                provider: provider.into(),
                recorded_at,
                prompt_tokens,
                completion_tokens,
                model: usage.model.clone(),
                ..usage
            })
            .unwrap();
    }
    assert_eq!(
        storage.llm_tokens_for_month("batch", december - 1).unwrap(),
        13
    );
    assert_eq!(storage.llm_tokens_for_month("batch", december).unwrap(), 12);
    assert_eq!(storage.llm_tokens_for_month("batch", january).unwrap(), 17);
    assert_eq!(
        storage.llm_tokens_for_month("local", december).unwrap(),
        666
    );
    assert_eq!(
        storage.llm_tokens_for_month("missing", december).unwrap(),
        0
    );
}

pub fn lineage_filters_scopes_and_deletes_edges(factory: Factory) {
    use asrv_storage::{LineageEdge, LineageNode, LineageScope};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let project = LineageScope::parse("project:fixture").unwrap();
    let vault = LineageScope::parse("vault:fixture").unwrap();
    let from = LineageNode {
        reference: "fixture/repo#1".into(),
        scope: project.clone(),
    };
    let to = LineageNode {
        reference: "vault:fixture:note".into(),
        scope: vault.clone(),
    };
    let edge = LineageEdge {
        from: from.clone(),
        to: to.clone(),
    };
    storage.upsert_lineage_edge(&edge).unwrap();
    // HTTP authorization controls whether the caller may supply extra scopes.
    let local = lineage(storage.as_ref(), &from.reference, &[]);
    assert_eq!(local.nodes, std::slice::from_ref(&from));
    assert!(local.boundary);
    assert!(!local.truncated);
    let expanded = lineage(
        storage.as_ref(),
        &from.reference,
        std::slice::from_ref(&vault),
    );
    assert_eq!(expanded.nodes, [from.clone(), to.clone()]);
    assert_eq!(expanded.edges, [(0, 1)].into());
    assert!(!expanded.boundary);
    let group = [project, vault.clone()].into_iter().collect();
    let asrv_storage::LineageLookup::Found(grouped) =
        storage.lineage(&from.reference, &[group], &[]).unwrap()
    else {
        panic!("expected lineage graph");
    };
    assert_eq!(grouped.nodes, [from.clone(), to]);
    assert!(!grouped.boundary);

    storage.delete_lineage_edge(&edge).unwrap();
    let remaining = lineage(storage.as_ref(), &from.reference, &[vault]);
    assert_eq!(remaining.nodes, [from]);
    assert!(remaining.edges.is_empty());
    assert!(!remaining.boundary);
}

fn lineage(
    storage: &dyn StorageBackend,
    reference: &str,
    extra: &[asrv_storage::LineageScope],
) -> asrv_storage::LineageGraph {
    let asrv_storage::LineageLookup::Found(graph) = storage.lineage(reference, &[], extra).unwrap()
    else {
        panic!("expected lineage graph");
    };
    graph
}

pub fn lineage_bounds_depth_and_node_count_including_cycles(factory: Factory) {
    use asrv_storage::{LineageEdge, LineageNode, LineageScope};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let scope = LineageScope::parse("project:fixture").unwrap();
    let node = |id: usize| LineageNode {
        reference: format!("task:fixture:{id:03}"),
        scope: scope.clone(),
    };
    let link = |from, to| {
        storage
            .upsert_lineage_edge(&LineageEdge {
                from: node(from),
                to: node(to),
            })
            .unwrap()
    };

    for i in 0..5 {
        link(i, i + 1);
    }
    let depth = lineage(storage.as_ref(), &node(0).reference, &[]);
    assert_eq!(depth.nodes, (0..=4).map(node).collect::<Vec<_>>());
    assert!(depth.truncated);
    assert!(!depth.boundary);

    link(2, 0);
    let cycle = lineage(storage.as_ref(), &node(0).reference, &[]);
    assert_eq!(cycle.nodes.len(), 6);
    assert_eq!(cycle.edges.len(), 6);
    assert!(!cycle.truncated);
    assert!(!cycle.boundary);

    for id in (6..=215).rev() {
        link(0, id);
    }
    let wide = lineage(storage.as_ref(), &node(0).reference, &[]);
    assert_eq!(wide.nodes.len(), 200);
    assert!(wide.truncated);
    assert!(!wide.boundary);
}

pub fn vmem_ownership_fences_regression_and_propagates_takeover_manifest(factory: Factory) {
    use asrv_storage::{IndexDelete, ProposalTarget, VaultOwnershipError, VmemIngest};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = |id: &str| ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: id.into(),
    };
    let keep = key("keep");
    let gone = key("gone");
    let purge = key("purge");
    let sha = "a".repeat(64);
    let old_sha = "b".repeat(64);
    let item = |key, machine_id, hash| IndexItem {
        key,
        machine_id,
        session_id: None,
        content_sha256: hash,
        body: "fixture",
        privacy_tier: PrivacyTier::Standard,
    };
    let batch = |machine_id, fingerprint, items, manifest| VmemIngest {
        machine_id,
        vault_id: "vault",
        revision: 1,
        fingerprint: [fingerprint; 32],
        items,
        manifest,
        remove: &[],
    };
    let initial = [
        item(&keep, "first", &sha),
        item(&gone, "first", &sha),
        item(&purge, "first", &sha),
    ];
    storage
        .ingest_vmem(batch("first", 1, &initial, None), 100)
        .unwrap();
    let stale = [item(&keep, "other", &old_sha)];
    let denied = storage
        .ingest_vmem(batch("other", 2, &stale, Some(&[])), 101)
        .err()
        .unwrap();
    assert!(matches!(
        denied.downcast_ref::<VaultOwnershipError>(),
        Some(VaultOwnershipError::WrongMachine)
    ));
    assert_eq!(
        storage.vmem_current_hash("vault", "keep").unwrap(),
        Some(sha.clone())
    );
    assert_eq!(storage.vmem_hashes("vault").unwrap().len(), 3);
    let audit = storage.take_over_vault("vault", "other", 102).unwrap();
    assert_eq!(audit.previous_machine_id.as_deref(), Some("first"));
    assert_eq!(audit.machine_id, "other");
    assert_eq!(audit.changed_at, 102);
    let manifest = ["keep".into(), "purge".into()];
    storage
        .ingest_vmem(batch("other", 3, &[], Some(&manifest)), 103)
        .unwrap();
    assert!(
        storage
            .vmem_current_hash("vault", "gone")
            .unwrap()
            .is_none()
    );
    assert_eq!(
        storage.vmem_current_hash("vault", "keep").unwrap(),
        Some(sha)
    );
    let request = IndexDelete {
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        item_id: Some("purge".into()),
    };
    assert!(storage.delete_vault_as_machine(&request, "first").is_err());
    assert_eq!(
        storage.delete_vault_as_machine(&request, "other").unwrap(),
        1
    );
}

pub fn proposal_lifecycle_preserves_rejection_and_link_binding(factory: Factory) {
    use asrv_storage::{
        ProposalAck, ProposalKind, ProposalSourceRef, ProposalStatus, ProposalTarget,
    };
    use serde_json::json;

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let source = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "source".into(),
    };
    let target = ItemKey {
        item_id: "target".into(),
        ..source.clone()
    };
    let old = "a".repeat(64);
    let next = "b".repeat(64);
    let target_sha = "c".repeat(64);
    super::core::seed_vmem(storage.as_ref(), &source, &old, "source");
    super::core::seed_vmem(storage.as_ref(), &target, &target_sha, "target");

    let mut summary = summary_draft(&old);
    summary.payload = json!({"text":"summary","expectedSha":old});
    let id = storage.insert_proposal(&summary).unwrap();
    storage
        .ack_proposal(
            id,
            &ProposalAck {
                status: ProposalStatus::Rejected,
                local_receipt_id: None,
            },
        )
        .unwrap();

    let mut link = summary_draft(&old);
    link.kind = ProposalKind::InferLink;
    link.payload = json!({"path":"notes/source.md","target":"target","expectedSha":old,"rationale":"first explanation"});
    link.source_refs.push(ProposalSourceRef {
        kind: ProposalTarget::Vmem,
        id: target.item_id.clone(),
        sha256: target_sha,
    });
    let link_id = storage.insert_proposal(&link).unwrap();
    super::core::seed_vmem(storage.as_ref(), &target, &next, "edited target");
    let page = storage.list_proposals(&pending_vmem("vault")).unwrap();
    assert_eq!(
        page.items
            .iter()
            .map(|proposal| proposal.id)
            .collect::<Vec<_>>(),
        [link_id]
    );

    storage
        .ack_proposal(
            link_id,
            &ProposalAck {
                status: ProposalStatus::Rejected,
                local_receipt_id: None,
            },
        )
        .unwrap();

    let mut stale = summary_draft(&old);
    stale.payload = json!({"text":"pending summary"});
    storage.insert_proposal(&stale).unwrap();

    super::core::seed_vmem(storage.as_ref(), &source, &next, "edited source");
    link.expected_sha = Some(next.clone());
    link.source_refs[0].sha256 = next.clone();
    link.source_refs[1].sha256 = next.clone();
    link.payload["expectedSha"] = json!(next);
    link.payload["rationale"] = json!("new explanation after the edit");
    assert_eq!(storage.insert_proposal(&link).unwrap(), link_id);

    summary.expected_sha = Some(next.clone());
    summary.source_refs[0].sha256 = next.clone();
    summary.payload["expectedSha"] = json!(next);
    assert_eq!(storage.insert_proposal(&summary).unwrap(), id);

    let mut expired = summary_draft(&next);
    expired.producer.created_at = "2000-01-01T00:00:00Z".into();
    expired.payload = json!({"text":"older proposal"});
    storage.insert_proposal(&expired).unwrap();

    assert!(
        storage
            .list_proposals(&pending_vmem("vault"))
            .unwrap()
            .items
            .is_empty()
    );
    assert_eq!(
        storage
            .ack_stale_proposals(ProposalTarget::Vmem, "other")
            .unwrap(),
        0
    );
    assert_eq!(
        storage
            .ack_stale_proposals(ProposalTarget::Vmem, "vault")
            .unwrap(),
        2
    );
    assert_eq!(
        storage
            .ack_stale_proposals(ProposalTarget::Vmem, "vault")
            .unwrap(),
        0
    );
}

pub fn distill_completion_retains_capture_provenance(factory: Factory) {
    use asrv_storage::{
        CaptureRow, CaptureSession, JobFinish, ProposalKind, ProposalPrivacyTier, ProposalStatus,
        ProposalTarget,
    };
    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let id = "a".repeat(64);
    let sha = "b".repeat(64);
    let input = CaptureSession {
        machine_id: "fixture".into(),
        project: "fixture".into(),
        session: "1234567890abcdef".into(),
        rows: vec![CaptureRow {
            id: id.clone(),
            sha256: sha.clone(),
            privacy_tier: ProposalPrivacyTier::Private,
            text: "Temporary capture fixture.".into(),
            paths: vec![],
        }],
    };
    assert!(storage.ingest_capture(&input, 100).unwrap());
    assert!(!storage.ingest_capture(&input, 100).unwrap());
    let lease = storage
        .lease_enrichment_job(101, Duration::from_secs(60), false, false, true, false)
        .unwrap()
        .unwrap();
    assert_eq!(
        storage.distill_input(&lease, 102).unwrap().unwrap().rows[0].sha256,
        sha
    );
    let mut draft = summary_draft(&sha);
    draft.target = ProposalTarget::Amem;
    draft.scope = input.project.clone();
    draft.kind = ProposalKind::Decision;
    draft.privacy_tier = Some(ProposalPrivacyTier::Private);
    draft.entry_id = Some(id.clone());
    draft.expected_sha = None;
    draft.source_refs[0].kind = ProposalTarget::Amem;
    draft.source_refs[0].id = id;
    let mut wrong = draft.clone();
    wrong.source_refs[0].sha256 = "c".repeat(64);
    assert!(storage.finish_distill(&lease, &[wrong], 103).is_err());
    assert_eq!(
        storage.finish_distill(&lease, &[draft], 104).unwrap(),
        JobFinish::Completed
    );
    assert!(storage.distill_input(&lease, 105).unwrap().is_none());
    let page = storage
        .list_proposals(&asrv_storage::ProposalQuery {
            target: ProposalTarget::Amem,
            scope: input.project,
            status: ProposalStatus::Pending,
            after_id: 0,
            limit: 5,
        })
        .unwrap();
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].draft.source_refs[0].sha256, sha);
}

/// `(kind, task)` of one amem entry, read with the raw driver.
pub type NoteFields = (Option<String>, Option<String>);

pub fn amem_kind_and_task_backfill_without_reembedding(
    factory: Factory,
    read: fn(&tempfile::TempDir, &str) -> NoteFields,
) {
    use asrv_storage::{AmemNote, EmbeddingNamespace};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let sha = "c".repeat(64);
    let key = |id: char| ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: id.to_string().repeat(32),
    };
    let (stored, legacy, raised) = (key('a'), key('b'), key('d'));
    let item = |key, tier| IndexItem {
        key,
        machine_id: "fixture",
        session_id: Some("session"),
        content_sha256: &sha,
        body: "fixture evidence",
        privacy_tier: tier,
    };
    let note = |kind, task| AmemNote {
        authored_at: "2026-01-01T00:00:00Z",
        kind,
        task,
    };
    let some = |kind: &str, task: &str| (Some(kind.to_owned()), Some(task.to_owned()));

    let first = storage
        .ingest_amem_notes(
            &[item(&stored, PrivacyTier::Private)],
            &[note(Some("fail"), Some("task-1"))],
            100,
        )
        .unwrap();
    assert_eq!(first.uploaded, 1);
    assert_eq!(read(&dir, &stored.item_id), some("fail", "task-1"));

    // Entries stored before the columns existed carry NULL.
    storage
        .ingest_amem(
            &[
                item(&legacy, PrivacyTier::Private),
                item(&raised, PrivacyTier::Standard),
            ],
            100,
        )
        .unwrap();
    assert_eq!(read(&dir, &legacy.item_id), (None, None));
    let namespace = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    super::core::write_active_vectors(storage.as_ref(), &namespace, |_| &[1.0, 0.0]);

    let repush = storage
        .ingest_amem_notes(
            &[
                item(&stored, PrivacyTier::Private),
                item(&legacy, PrivacyTier::Private),
            ],
            &[
                note(Some("decision"), Some("task-9")),
                note(Some("finding"), None),
            ],
            101,
        )
        .unwrap();
    assert_eq!(
        (repush.uploaded, repush.deduped, repush.queued_embeddings),
        (0, 2, 0)
    );
    assert_eq!(read(&dir, &stored.item_id), some("fail", "task-1"));
    assert_eq!(read(&dir, &legacy.item_id), (Some("finding".into()), None));
    storage
        .ingest_amem_notes(
            &[item(&legacy, PrivacyTier::Private)],
            &[note(Some("contract"), Some("task-2"))],
            102,
        )
        .unwrap();
    assert_eq!(read(&dir, &legacy.item_id), some("finding", "task-2"));

    let raise = storage
        .ingest_amem_notes(
            &[item(&raised, PrivacyTier::Private)],
            &[note(Some("preference"), Some("task-3"))],
            103,
        )
        .unwrap();
    assert_eq!((raise.uploaded, raise.deduped), (1, 0));
    assert_eq!(read(&dir, &raised.item_id), some("preference", "task-3"));
}

pub fn skill_candidates_persist_decisions_freshness_and_recipe_deduplication(factory: Factory) {
    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let project = "project";
    let keys = (0..3)
        .map(|index| ItemKey {
            scope: ItemScope::Amem,
            scope_id: project.into(),
            item_id: format!("entry-{index}"),
        })
        .collect::<Vec<_>>();
    let hashes = ["a".repeat(64), "b".repeat(64), "c".repeat(64)];
    let bodies = ["failure one", "failure two", "failure three"];
    let tasks = ["task-a", "task-b", "task-b"];
    let items = (0..3)
        .map(|index| IndexItem {
            key: &keys[index],
            machine_id: "fixture",
            session_id: Some("session"),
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

    let scopes = vec![LineageScope::parse("project:project").unwrap()];
    let group_sha256 = skill_candidate_group_sha256(&scopes);
    let recipe = "d".repeat(64);
    let queue = NewSkillCandidateJob {
        dedupe_key: "skill-candidate-fixture".into(),
        group_scopes: scopes.clone(),
        group_sha256: group_sha256.clone(),
        seed_ref: "mem:entry-0".into(),
        cluster_sha256: "c".repeat(64),
        recipe: recipe.clone(),
    };
    assert!(
        storage
            .queue_skill_candidate_job(&queue, 100)
            .unwrap()
            .is_some()
    );
    let lease = storage
        .lease_enrichment_job(100, LEASE, true, true, true, true)
        .unwrap()
        .unwrap();
    assert_eq!(lease.kind, asrv_storage::SKILL_MINER);
    let sources = (0..3)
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
        .collect::<Vec<_>>();
    let draft = NewSkillCandidate {
        group_scopes: scopes,
        group_sha256,
        seed_ref: "mem:entry-0".into(),
        recipe,
        kind: SkillCandidateKind::Skill,
        draft: "Observed 2026-12-01. Recheck after the next review.".into(),
        sources,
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
            .finish_skill_candidate_job(&lease, Some(&draft), 101)
            .unwrap(),
        asrv_storage::JobFinish::Completed
    );
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    let candidate = &candidates[0];
    let id = candidate.id.clone();
    assert_eq!(candidate.origin, "model-derived");
    assert_eq!(candidate.status, SkillCandidateStatus::Pending);
    assert_eq!(candidate.privacy_tier, "private");
    assert!(!candidate.stale);
    assert!(
        storage
            .queue_skill_candidate_job(&queue, 102)
            .unwrap()
            .is_none()
    );
    let decided = storage
        .decide_skill_candidate(&id, SkillCandidateStatus::Rejected, 103)
        .unwrap()
        .unwrap();
    assert_eq!(decided.status, SkillCandidateStatus::Rejected);
    assert_eq!(decided.decided_at, Some(103));

    let barrier = storage.begin_amem_reconcile("fixture", project).unwrap();
    assert_eq!(
        storage
            .reconcile_amem(&AmemReconcile {
                machine_id: "fixture".into(),
                project_id: project.into(),
                barrier,
                entry_ids: vec!["entry-1".into(), "entry-2".into()],
                screened_entry_ids: vec![],
            })
            .unwrap(),
        1
    );
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert!(candidates[0].stale);
    assert_eq!(candidates[0].status, SkillCandidateStatus::Rejected);

    let replacement_hash = "f".repeat(64);
    let replacement = IndexItem {
        key: &keys[0],
        machine_id: "fixture",
        session_id: Some("session"),
        content_sha256: &replacement_hash,
        body: "failure one with changed content",
        privacy_tier: PrivacyTier::Private,
    };
    let replacement_note = AmemNote {
        authored_at: "2026-12-02T00:00:00Z",
        kind: Some("fail"),
        task: Some(tasks[0]),
    };
    storage
        .ingest_amem_notes(&[replacement], &[replacement_note], 104)
        .unwrap();
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert!(
        candidates[0].stale,
        "changed source hash must be reported stale"
    );
}

pub fn skill_candidate_jobs_requeue_only_without_a_model_answer(factory: Factory) {
    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let scopes = vec![LineageScope::parse("project:project").unwrap()];
    let queue = NewSkillCandidateJob {
        dedupe_key: "skill-candidate-requeue".into(),
        group_sha256: skill_candidate_group_sha256(&scopes),
        group_scopes: scopes,
        seed_ref: "mem:entry-0".into(),
        cluster_sha256: "c".repeat(64),
        recipe: "d".repeat(64),
    };
    let lease = |now| {
        storage
            .lease_enrichment_job(now, LEASE, true, true, true, true)
            .unwrap()
    };
    let usage = |job_id, status| LlmUsage {
        job_id,
        task_class: LlmTaskClass::SkillMiner,
        provider: "fixture".into(),
        model: "fixture-model".into(),
        prompt_tokens: None,
        completion_tokens: None,
        latency_ms: 1,
        recorded_at: Some(100),
        status,
    };

    storage.queue_skill_candidate_job(&queue, 100).unwrap();
    // More rounds than one retry budget. The attempt is the lease fence, so it never repeats.
    for (round, now) in (100..110).enumerate() {
        let job = lease(now).expect("a job without a model answer is queued again");
        assert_eq!(job.attempt as usize, round + 1);
        storage
            .record_llm_usage(&usage(job.id, LlmUsageStatus::ProviderError))
            .unwrap();
        storage.finish_skill_candidate_job(&job, None, now).unwrap();
        assert!(lease(now).is_none());
        storage.queue_skill_candidate_job(&queue, now + 1).unwrap();
    }
    let job = lease(110).unwrap();
    storage
        .record_llm_usage(&usage(job.id, LlmUsageStatus::Generated))
        .unwrap();
    storage.finish_skill_candidate_job(&job, None, 110).unwrap();
    storage.queue_skill_candidate_job(&queue, 111).unwrap();
    assert!(lease(111).is_none(), "an answered job is never asked again");
}

fn insert_skill_candidate_fixture(storage: &dyn StorageBackend, body: &str) -> String {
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
            body,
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

    let group_scopes = vec![LineageScope::parse("project:project").unwrap()];
    let group_sha256 = skill_candidate_group_sha256(&group_scopes);
    let recipe = "d".repeat(64);
    let seed_ref = "mem:entry-0".to_owned();
    let job = NewSkillCandidateJob {
        dedupe_key: "skill-candidate-purge-fixture".into(),
        group_scopes: group_scopes.clone(),
        group_sha256: group_sha256.clone(),
        seed_ref: seed_ref.clone(),
        cluster_sha256: "c".repeat(64),
        recipe: recipe.clone(),
    };
    assert!(
        storage
            .queue_skill_candidate_job(&job, 100)
            .unwrap()
            .is_some()
    );
    let lease = storage
        .lease_enrichment_job(100, LEASE, false, false, false, true)
        .unwrap()
        .unwrap();
    let sources = (0..3)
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
        .collect();
    let candidate = NewSkillCandidate {
        group_scopes,
        group_sha256,
        seed_ref,
        recipe,
        kind: SkillCandidateKind::Skill,
        draft: "Observed 2026-12-01. Recheck the next review.".into(),
        sources,
        privacy_tier: PrivacyTier::Standard,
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

pub fn skill_candidate_purges_remove_drafts_and_ordinary_reconcile_reports_stale(factory: Factory) {
    use asrv_index::ScreenPolicy;
    use asrv_storage::IndexDelete;

    let delete_dir = tempdir().unwrap();
    let delete_storage = factory(&delete_dir);
    insert_skill_candidate_fixture(delete_storage.as_ref(), "failure evidence");
    assert_eq!(
        delete_storage
            .delete_indexed(&IndexDelete {
                target: ProposalTarget::Amem,
                scope: "project".into(),
                item_id: Some("entry-0".into()),
            })
            .unwrap(),
        1
    );
    assert!(delete_storage.list_skill_candidates(10).unwrap().is_empty());

    let gone_dir = tempdir().unwrap();
    let gone_storage = factory(&gone_dir);
    insert_skill_candidate_fixture(gone_storage.as_ref(), "failure evidence");
    let barrier = gone_storage
        .begin_amem_reconcile("fixture", "project")
        .unwrap();
    gone_storage
        .reconcile_amem(&AmemReconcile {
            machine_id: "fixture".into(),
            project_id: "project".into(),
            barrier,
            entry_ids: vec!["entry-1".into(), "entry-2".into()],
            screened_entry_ids: vec![],
        })
        .unwrap();
    let stale = gone_storage.list_skill_candidates(10).unwrap();
    assert_eq!(stale.len(), 1);
    assert!(stale[0].stale);
    assert_eq!(
        gone_storage
            .delete_indexed(&IndexDelete {
                target: ProposalTarget::Amem,
                scope: "project".into(),
                item_id: Some("entry-0".into()),
            })
            .unwrap(),
        0
    );
    assert!(gone_storage.list_skill_candidates(10).unwrap().is_empty());

    let screen_dir = tempdir().unwrap();
    let screen_storage = factory(&screen_dir);
    insert_skill_candidate_fixture(screen_storage.as_ref(), "failure contains blocked-marker");
    let policy = ScreenPolicy::new(&[], &["blocked-marker"]).unwrap();
    assert_eq!(screen_storage.rescreen_indexed(&policy).unwrap().removed, 3);
    assert!(screen_storage.list_skill_candidates(10).unwrap().is_empty());

    let reconcile_dir = tempdir().unwrap();
    let reconcile_storage = factory(&reconcile_dir);
    insert_skill_candidate_fixture(reconcile_storage.as_ref(), "failure evidence");
    let barrier = reconcile_storage
        .begin_amem_reconcile("fixture", "project")
        .unwrap();
    assert_eq!(
        reconcile_storage
            .reconcile_amem(&AmemReconcile {
                machine_id: "fixture".into(),
                project_id: "project".into(),
                barrier,
                entry_ids: vec!["entry-1".into(), "entry-2".into()],
                screened_entry_ids: vec!["entry-0".into()],
            })
            .unwrap(),
        1
    );
    assert!(
        reconcile_storage
            .list_skill_candidates(10)
            .unwrap()
            .is_empty()
    );
}

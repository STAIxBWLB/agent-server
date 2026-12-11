use std::time::Duration;

use asrv_storage::{JobErrorClass, MachineMeta, NewJob, StorageBackend};
use tempfile::tempdir;

use crate::Factory;

const LEASE: Duration = Duration::from_secs(10);

fn enqueue(storage: &dyn StorageBackend, max_attempts: u32) -> i64 {
    storage
        .enqueue_job(
            NewJob {
                dedupe_key: "test-key",
                kind: "test-job",
                max_attempts,
            },
            100,
        )
        .unwrap()
}

pub fn deduplicates_jobs_and_fences_expired_leases_across_reopen(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    let id = enqueue(storage.as_ref(), 2);
    assert_eq!(enqueue(storage.as_ref(), 2), id);
    assert_eq!(storage.stats().unwrap().jobs.queued, 1);
    let abandoned = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert_eq!(abandoned.id, id);
    drop(storage);

    let resumed = factory(&data);
    assert!(resumed.lease_next_job(109, LEASE).unwrap().is_none());
    let recovered = resumed.lease_next_job(110, LEASE).unwrap().unwrap();
    assert_eq!(recovered.id, id);
    assert_eq!(recovered.attempt, 2);
    assert!(!resumed.complete_job(&abandoned, 110).unwrap());
    assert!(
        !resumed
            .fail_job(&abandoned, 110, JobErrorClass::Transient)
            .unwrap()
    );
    assert!(
        resumed
            .fail_job(&recovered, 111, JobErrorClass::UnsupportedKind)
            .unwrap()
    );
    assert_eq!(resumed.stats().unwrap().jobs.dead_letter, 1);
    let dead = resumed.list_dead_letter_jobs(1).unwrap().pop().unwrap();
    assert_eq!(dead.id, id);
    assert_eq!(dead.attempts, 2);
    assert_eq!(dead.error, JobErrorClass::UnsupportedKind);
    assert_eq!(enqueue(resumed.as_ref(), 2), id);
    assert!(resumed.lease_next_job(200, LEASE).unwrap().is_none());
}

pub fn retries_failed_jobs_and_dead_letters_exhausted_crash_leases(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    let id = enqueue(storage.as_ref(), 2);
    let first_attempt = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert!(
        storage
            .fail_job(&first_attempt, 100, JobErrorClass::Transient)
            .unwrap()
    );
    assert_eq!(storage.stats().unwrap().jobs.failed, 1);
    assert!(storage.lease_next_job(101, LEASE).unwrap().is_none());
    let final_attempt = storage.lease_next_job(102, LEASE).unwrap().unwrap();
    assert_eq!(final_attempt.id, id);
    assert!(!storage.complete_job(&final_attempt, 112).unwrap());
    assert!(storage.lease_next_job(112, LEASE).unwrap().is_none());
    let dead = storage.list_dead_letter_jobs(1).unwrap().pop().unwrap();
    assert_eq!(dead.error, JobErrorClass::LeaseExpired);
}

pub fn advances_scoped_cursors_monotonically(factory: Factory) {
    let source = tempdir().unwrap();
    let storage = factory(&source);
    assert_eq!(
        storage.ping().unwrap(),
        storage.stats().unwrap().schema_version
    );
    assert!(storage.advance_cursor("machine", "events", "a", 7).is_err());
    storage
        .upsert_machine(MachineMeta {
            machine_id: "machine",
            last_seen_at: 100,
        })
        .unwrap();
    let cursor =
        |db: &dyn StorageBackend, scope| db.get_cursor("machine", "events", scope).unwrap();
    assert_eq!(cursor(storage.as_ref(), "a"), None);
    for value in [7, u64::MAX, 6] {
        storage
            .advance_cursor("machine", "events", "a", value)
            .unwrap();
    }
    assert_eq!(cursor(storage.as_ref(), "a"), Some(u64::MAX));
    assert_eq!(cursor(storage.as_ref(), "b"), None);
}

pub fn ingests_vmem_with_replay_and_revision_fences(factory: Factory) {
    use asrv_storage::{
        IndexItem, IngestRevisionConflict, ItemKey, ItemScope, PrivacyTier, SearchFilter,
        VmemIngest,
    };

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "source".into(),
    };
    let sha = "a".repeat(64);
    let items = [IndexItem {
        key: &key,
        machine_id: "fixture",
        session_id: None,
        content_sha256: &sha,
        body: "fixture body",
        privacy_tier: PrivacyTier::Standard,
    }];
    let batch = |fingerprint| VmemIngest {
        machine_id: "fixture",
        vault_id: "vault",
        revision: 1,
        fingerprint,
        items: &items,
        manifest: None,
        remove: &[],
    };
    assert_eq!(
        storage.ingest_vmem(batch([1; 32]), 100).unwrap().uploaded,
        1
    );
    assert_eq!(storage.ingest_vmem(batch([1; 32]), 101).unwrap().deduped, 1);
    assert!(
        storage
            .ingest_vmem(batch([2; 32]), 102)
            .err()
            .unwrap()
            .is::<IngestRevisionConflict>()
    );
    let cursors = storage.ingest_cursors("fixture").unwrap();
    assert_eq!(cursors.len(), 1);
    assert_eq!(cursors[0].scope_id, "vault");
    assert_eq!(cursors[0].revision, 1);
    let hits = storage
        .lexical_search("fixture", SearchFilter::default(), 10)
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, key);
    assert_eq!(hits[0].content_sha256, sha);
    let details = storage.search_details(&key, &sha).unwrap().unwrap();
    assert_eq!(details.machine_id, "fixture");
    assert!(details.snippet.contains("fixture"));
}

pub fn seed_vmem(storage: &dyn StorageBackend, key: &asrv_storage::ItemKey, sha: &str, body: &str) {
    storage
        .upsert_items(&[asrv_storage::IndexItem {
            key,
            machine_id: "fixture",
            session_id: None,
            content_sha256: sha,
            body,
            privacy_tier: asrv_storage::PrivacyTier::Standard,
        }])
        .unwrap();
}

pub fn write_active_vectors(
    storage: &dyn StorageBackend,
    namespace: &asrv_storage::EmbeddingNamespace<'_>,
    vector: impl Fn(&asrv_storage::EmbeddingCandidate) -> &'static [f32],
) {
    use asrv_storage::{EmbeddingOutcome, EmbeddingResult, EmbeddingStage};
    let stage = EmbeddingStage::new("fixture".into(), namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let lease = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert_eq!(
        storage
            .embedding_stage(lease.id)
            .unwrap()
            .unwrap()
            .namespace_id,
        stage.namespace_id
    );
    let candidates = storage.embedding_candidates(&stage, 50).unwrap();
    let results = candidates
        .iter()
        .map(|item| EmbeddingResult {
            item,
            outcome: EmbeddingOutcome::Written {
                values: vector(item),
                upstream_model: "emb-fixture",
            },
        })
        .collect::<Vec<_>>();
    storage
        .finish_embedding_batch(&lease, namespace, &results, 100)
        .unwrap();
    assert_eq!(
        storage
            .embedding_progress(&stage.namespace_id)
            .unwrap()
            .written,
        results.len() as u64
    );
    storage.switch_embedding(&stage.namespace_id).unwrap();
    assert_eq!(
        storage.active_embedding_namespace().unwrap().as_deref(),
        Some(stage.namespace_id.as_str())
    );
    assert_eq!(
        storage.active_embedding_stage().unwrap().unwrap().provider,
        "fixture"
    );
}

pub fn embeds_exact_float32_vectors_with_stable_ties(factory: Factory) {
    use asrv_storage::{EmbeddingNamespace, ItemKey, ItemScope, SearchFilter};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let sha = "a".repeat(64);
    for stem in ["z-tie", "a-tie", "different"] {
        seed_vmem(
            storage.as_ref(),
            &ItemKey {
                scope: ItemScope::Vmem,
                scope_id: "vault".into(),
                item_id: stem.into(),
            },
            &sha,
            "fixture",
        );
    }
    let namespace = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    let top: &[f32] = &[0.6, 0.8];
    let vector = |item: &asrv_storage::EmbeddingCandidate| -> &'static [f32] {
        if item.key.item_id == "different" {
            &[0.0, 1.0]
        } else {
            &[0.6, 0.8]
        }
    };
    write_active_vectors(storage.as_ref(), &namespace, vector);
    let filter = || SearchFilter {
        scope: Some(ItemScope::Vmem),
        project_id: None,
        vault_id: Some("vault"),
    };
    let hits = storage
        .vector_search(&namespace, &[1.0, 0.0], filter(), 3)
        .unwrap();
    assert_eq!(
        hits.iter()
            .map(|hit| hit.key.item_id.as_str())
            .collect::<Vec<_>>(),
        ["a-tie", "z-tie", "different"]
    );
    for (hit, expected) in hits.iter().zip([0.6, 0.6, 0.0]) {
        assert!((hit.score - expected).abs() <= 1e-6);
        assert_eq!(hit.content_sha256, sha);
    }
    let other = EmbeddingNamespace {
        version: "2",
        ..namespace.clone()
    };
    assert!(
        storage
            .vector_search(&other, &[1.0, 0.0], filter(), 3)
            .unwrap()
            .is_empty()
    );
    let delta = storage
        .enrichment_delta("vault", &namespace.id(), 0, 10)
        .unwrap();
    assert_eq!(delta.len(), 3);
    for entry in delta {
        let expected = if entry.stem == "different" {
            &[0.0, 1.0]
        } else {
            top
        };
        assert_eq!(
            entry.bytes,
            expected
                .iter()
                .flat_map(|&value| f32::to_le_bytes(value))
                .collect::<Vec<_>>()
        );
        assert_eq!(entry.expected_sha, sha);
        assert_eq!(entry.model, namespace.model);
        assert_eq!(entry.version, namespace.version);
        assert_eq!(entry.dimensions, 2);
        assert_eq!(entry.upstream_model.as_deref(), Some("emb-fixture"));
    }
}

pub fn put_vectors_keeps_namespaces_separate(factory: Factory) {
    use asrv_storage::{EmbeddingNamespace, ItemKey, ItemScope, ItemVector, SearchFilter};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "source".into(),
    };
    let sha = "a".repeat(64);
    seed_vmem(storage.as_ref(), &key, &sha, "fixture");
    let first = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    let second = EmbeddingNamespace {
        model: "emb-other",
        version: "2",
        dimensions: 3,
    };
    // The public delta reads only worker-published revisions. Seed a delta in
    // each namespace, then verify that it reads the bytes written by put_vectors.
    write_active_vectors(storage.as_ref(), &first, |_| &[1.0, 0.0]);
    write_active_vectors(storage.as_ref(), &second, |_| &[0.0, 0.0, 1.0]);
    let write = |namespace: &EmbeddingNamespace<'_>, values: &[f32]| {
        storage.put_vectors(
            namespace,
            &[ItemVector {
                key: &key,
                expected_sha256: &sha,
                values,
            }],
        )
    };
    let first_values = [0.8_f32, 0.6];
    let second_values = [0.6_f32, 0.8, 0.0];
    assert_eq!(write(&first, &first_values).unwrap().written, 1);
    assert!(write(&second, &first_values).is_err());
    assert_eq!(write(&second, &second_values).unwrap().written, 1);

    for (namespace, values) in [
        (&first, first_values.as_slice()),
        (&second, second_values.as_slice()),
    ] {
        let delta = storage
            .enrichment_delta("vault", &namespace.id(), 0, 10)
            .unwrap();
        let [item] = delta.as_slice() else {
            panic!("expected one vector in this namespace");
        };
        assert_eq!(
            item.bytes,
            values
                .iter()
                .flat_map(|value| value.to_le_bytes())
                .collect::<Vec<_>>()
        );
        assert_eq!(item.expected_sha, sha);
        assert_eq!(item.model, namespace.model);
        assert_eq!(item.version, namespace.version);
        assert_eq!(item.dimensions as usize, namespace.dimensions);
        let hits = storage
            .vector_search(namespace, values, SearchFilter::default(), 10)
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].key, key);
        assert!((hits[0].score - 1.0).abs() <= 1e-6);
    }
}

pub fn amem_dedupe_preserves_attribution_and_fences_tier_changes(factory: Factory) {
    use asrv_storage::{
        EmbeddingNamespace, EmbeddingStage, IndexError, IndexItem, ItemKey, ItemScope, ItemVector,
        PrivacyTier, SearchFilter,
    };
    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "fixture".into(),
        item_id: "a".repeat(32),
    };
    let sha = "b".repeat(64);
    let item = |machine_id, privacy_tier| IndexItem {
        key: &key,
        machine_id,
        session_id: Some("fixture-session"),
        content_sha256: &sha,
        body: "fixture private evidence",
        privacy_tier,
    };
    assert_eq!(
        storage
            .ingest_amem(&[item("fixture", PrivacyTier::Standard)], 100)
            .unwrap()
            .uploaded,
        1
    );
    assert_eq!(
        storage
            .ingest_amem(&[item("fixture", PrivacyTier::Standard)], 101)
            .unwrap()
            .deduped,
        1
    );
    let error = storage
        .ingest_amem(&[item("different", PrivacyTier::Standard)], 102)
        .err()
        .unwrap();
    assert!(
        matches!(error.downcast_ref::<IndexError>(), Some(IndexError::Conflict(found)) if found==&key)
    );
    let namespace = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    storage
        .put_vectors(
            &namespace,
            &[ItemVector {
                key: &key,
                expected_sha256: &sha,
                values: &[1.0, 0.0],
            }],
        )
        .unwrap();
    assert_eq!(
        storage
            .vector_search(&namespace, &[1.0, 0.0], SearchFilter::default(), 10)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        storage
            .ingest_amem(&[item("fixture", PrivacyTier::Private)], 103)
            .unwrap()
            .uploaded,
        1
    );
    assert!(
        storage
            .vector_search(&namespace, &[1.0, 0.0], SearchFilter::default(), 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        storage
            .ingest_amem(&[item("fixture", PrivacyTier::Standard)], 104)
            .is_err()
    );
    let stage = EmbeddingStage::new("fixture".into(), &namespace, false);
    storage.stage_embedding(&stage, 105).unwrap();
    let candidates = storage.embedding_candidates(&stage, 10).unwrap();
    let [candidate] = candidates.as_slice() else {
        panic!("expected the tightened item");
    };
    assert_eq!(candidate.key, key);
    assert_eq!(candidate.privacy_tier, PrivacyTier::Private);
    assert!(candidate.body.is_empty());
}

pub fn ingests_large_bodies_and_preserves_embedding_input(factory: Factory) {
    use std::fmt::Write;

    use asrv_storage::{
        EmbeddingNamespace, EmbeddingStage, IndexItem, ItemKey, ItemScope, PrivacyTier,
        SearchFilter, VmemIngest,
    };

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "large".into(),
    };
    let sha = "b".repeat(64);
    // Distinct lexemes exceed the PostgreSQL tsvector budget without a prefix
    // bound. Repeating a single token would not exercise that failure.
    let mut body = "fixturelead ".to_owned();
    for index in 0..90_000 {
        write!(body, "uniquelexeme{index:08} ").unwrap();
    }
    body.push_str("fixturetail");
    assert!(body.len() > 1024 * 1024);
    let items = [IndexItem {
        key: &key,
        machine_id: "fixture",
        session_id: None,
        content_sha256: &sha,
        body: &body,
        privacy_tier: PrivacyTier::Standard,
    }];
    let report = storage
        .ingest_vmem(
            VmemIngest {
                machine_id: "fixture",
                vault_id: "vault",
                revision: 1,
                fingerprint: [1; 32],
                items: &items,
                manifest: None,
                remove: &[],
            },
            100,
        )
        .unwrap();
    assert_eq!(report.uploaded, 1);
    let lexical = storage
        .lexical_search("fixturelead", SearchFilter::default(), 10)
        .unwrap();
    assert_eq!(lexical.len(), 1);
    assert_eq!(lexical[0].key, key);
    let namespace = EmbeddingNamespace {
        model: "emb-fixture",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &namespace, true);
    storage.stage_embedding(&stage, 101).unwrap();
    let candidates = storage.embedding_candidates(&stage, 10).unwrap();
    let [candidate] = candidates.as_slice() else {
        panic!("expected large indexed item");
    };
    assert_eq!(candidate.body, body);
    assert_eq!(candidate.content_sha256, sha);
}

pub fn rejects_blank_ingest_attribution(factory: Factory) {
    use asrv_storage::{IndexError, IndexItem, ItemKey, ItemScope, PrivacyTier, SearchFilter};

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let sha = "b".repeat(64);
    for (scope_id, item_id, machine_id) in [
        ("fixture", " \t", "machine"),
        (" \n", "entry", "machine"),
        ("fixture", "entry", " \t"),
    ] {
        let key = ItemKey {
            scope: ItemScope::Amem,
            scope_id: scope_id.into(),
            item_id: item_id.into(),
        };
        let error = storage
            .ingest_amem(
                &[IndexItem {
                    key: &key,
                    machine_id,
                    session_id: Some("fixture-session"),
                    content_sha256: &sha,
                    body: "fixture",
                    privacy_tier: PrivacyTier::Standard,
                }],
                100,
            )
            .err()
            .expect("blank attribution must be refused");
        assert!(matches!(
            error.downcast_ref::<IndexError>(),
            Some(IndexError::Invalid(
                "scope, item, and machine IDs are required"
            ))
        ));
    }
    assert_eq!(storage.stats().unwrap().machine_count, 0);
    assert!(
        storage
            .lexical_search("fixture", SearchFilter::default(), 10)
            .unwrap()
            .is_empty()
    );
}

pub fn cjk_search_preserves_runs_and_latin_ranking(factory: Factory) {
    use asrv_storage::{
        IndexDelete, IndexItem, ItemKey, ItemScope, PrivacyTier, ProposalTarget, SearchFilter,
    };

    let dir = tempdir().unwrap();
    let storage = factory(&dir);
    let write = |id: &str, body: &str, sha: &str| {
        storage
            .upsert_items(&[IndexItem {
                key: &ItemKey {
                    scope: ItemScope::Vmem,
                    scope_id: "vault".into(),
                    item_id: id.into(),
                },
                machine_id: "fixture",
                session_id: None,
                content_sha256: sha,
                body,
                privacy_tier: PrivacyTier::Standard,
            }])
            .unwrap();
    };
    let search = |query| {
        storage
            .lexical_search(query, SearchFilter::default(), 10)
            .unwrap()
    };
    let ids = |query| {
        search(query)
            .into_iter()
            .map(|hit| hit.key.item_id)
            .collect::<Vec<_>>()
    };
    let first = "a".repeat(64);
    let second = "b".repeat(64);
    write("a-inflected", "archive archive 사업단은 보고서", &first);
    write("b-exact", "archive 사업단", &first);
    write("c-separated", "archive 사업 업단", &first);
    write("d-repeated", &format!("{}나", "가".repeat(301)), &first);

    assert_eq!(ids("사업단"), ["b-exact", "a-inflected"]);
    assert_eq!(ids("사업단 archive"), ["b-exact", "a-inflected"]);
    assert!(ids("사업단 absent").is_empty());
    assert_eq!(ids("사업단 보고서"), ["a-inflected"]);
    assert_eq!(ids("가가나"), ["d-repeated"]);
    // Both individual grams occur in c-separated, but the complete run does not.
    assert!(ids("사업 업단").contains(&"c-separated".to_owned()));
    assert!(!ids("사업단").contains(&"c-separated".to_owned()));

    let latin = |query| {
        search(query)
            .into_iter()
            .map(|hit| (hit.key, hit.score.to_bits()))
            .collect::<Vec<_>>()
    };
    let baseline = latin("archive");
    assert_eq!(baseline[0].0.item_id, "a-inflected");
    write("b-exact", "archive 신규", &second);
    assert_eq!(latin("archive"), baseline);
    assert_eq!(ids("사업단"), ["a-inflected"]);
    assert_eq!(ids("신규"), ["b-exact"]);
    assert_eq!(
        storage
            .delete_indexed(&IndexDelete {
                target: ProposalTarget::Vmem,
                scope: "vault".into(),
                item_id: Some("a-inflected".into()),
            })
            .unwrap(),
        1
    );
    assert!(ids("사업단").is_empty());
}

fn legacy(storage: &dyn StorageBackend, key: &str, kind: &str) -> i64 {
    storage
        .enqueue_job(
            NewJob {
                dedupe_key: key,
                kind,
                max_attempts: 90,
            },
            0,
        )
        .unwrap()
}

pub fn clamps_enrichment_budgets_persisted_by_older_versions(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    legacy(storage.as_ref(), "legacy", asrv_storage::VMEM_ENRICH);
    legacy(storage.as_ref(), "other", "embed_batch");
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 1);
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 0);
    let mut now = 0;
    // One extra round covers the embedding job that is leased first.
    for _ in 0..=asrv_storage::MAX_TOTAL_ATTEMPTS {
        now += 1000;
        let lease = storage
            .lease_configured_job(now, LEASE, true, false)
            .unwrap()
            .unwrap();
        if lease.kind != asrv_storage::VMEM_ENRICH {
            assert!(storage.complete_job(&lease, now).unwrap());
            continue;
        }
        storage
            .fail_job(&lease, now, JobErrorClass::Transient)
            .unwrap();
    }
    let dead = storage.list_dead_letter_jobs(5).unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].kind, asrv_storage::VMEM_ENRICH);
    assert_eq!(dead[0].attempts, asrv_storage::MAX_TOTAL_ATTEMPTS);
}

pub fn terminalizes_legacy_rows_at_the_ceiling_including_held_leases(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    let id = legacy(storage.as_ref(), "held", asrv_storage::VMEM_ENRICH);
    let mut now = 0;
    for _ in 1..asrv_storage::MAX_TOTAL_ATTEMPTS {
        now += 1000;
        let lease = storage
            .lease_configured_job(now, LEASE, true, false)
            .unwrap()
            .unwrap();
        storage
            .fail_job(&lease, now, JobErrorClass::Transient)
            .unwrap();
    }
    now += 1000;
    let held = storage
        .lease_configured_job(now, LEASE, true, false)
        .unwrap()
        .unwrap();
    assert_eq!(
        (held.id, held.attempt),
        (id, asrv_storage::MAX_TOTAL_ATTEMPTS)
    );
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 1);
    assert!(storage.list_dead_letter_jobs(5).unwrap().is_empty());
    now += 1000;
    assert!(
        storage
            .lease_configured_job(now, LEASE, true, false)
            .unwrap()
            .is_none()
    );
    let dead = storage.list_dead_letter_jobs(5).unwrap();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].error, JobErrorClass::LeaseExpired);
}

pub fn recovers_many_expired_legacy_leases_concurrently(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    let kinds = [
        asrv_storage::VMEM_ENRICH,
        asrv_storage::AMEM_HYGIENE,
        asrv_storage::VMEM_ENRICH,
    ];
    for (index, kind) in kinds.iter().enumerate() {
        legacy(storage.as_ref(), &format!("crash-{index}"), kind);
    }
    // Held leases outlast the setup loop, then all expire together.
    const LONG: Duration = Duration::from_secs(10_000_000);
    let mut now = 0;
    for _ in 0..asrv_storage::MAX_TOTAL_ATTEMPTS * kinds.len() as u32 {
        now += 1000;
        let lease = storage
            .lease_configured_job(now, LONG, true, true)
            .unwrap()
            .unwrap();
        if lease.attempt < asrv_storage::MAX_TOTAL_ATTEMPTS {
            storage
                .fail_job(&lease, now, JobErrorClass::Transient)
                .unwrap();
        }
    }
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 3);
    now += LONG.as_secs() as i64 + 1;
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                assert!(
                    storage
                        .lease_configured_job(now, LEASE, true, true)
                        .unwrap()
                        .is_none()
                );
            });
        }
    });
    let dead = storage.list_dead_letter_jobs(10).unwrap();
    assert_eq!(dead.len(), 3);
    assert!(
        dead.iter()
            .all(|job| job.error == JobErrorClass::LeaseExpired)
    );
}

pub fn extending_a_lease_never_shortens_it(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    enqueue(storage.as_ref(), 3);
    let lease = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert!(
        storage
            .extend_job_lease(&lease, 101, Duration::from_secs(60))
            .unwrap()
    );
    assert!(
        storage
            .extend_job_lease(&lease, 102, Duration::from_secs(1))
            .unwrap()
    );
    assert!(storage.lease_next_job(150, LEASE).unwrap().is_none());
    assert!(storage.complete_job(&lease, 150).unwrap());
}

pub fn dead_letters_failed_legacy_rows_at_the_ceiling(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    let mut now = 0;
    // Exhaust one job at a time so worker kind preference cannot skew attempts.
    for kind in [asrv_storage::VMEM_ENRICH, asrv_storage::AMEM_HYGIENE] {
        legacy(storage.as_ref(), kind, kind);
        for _ in 0..asrv_storage::MAX_TOTAL_ATTEMPTS {
            now += 1000;
            let lease = storage
                .lease_configured_job(now, LEASE, true, true)
                .unwrap()
                .unwrap();
            assert_eq!(lease.kind, kind);
            storage
                .fail_job(&lease, now, JobErrorClass::Transient)
                .unwrap();
        }
    }
    assert!(storage.list_dead_letter_jobs(5).unwrap().is_empty());
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 2);
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 0);
    let dead = storage.list_dead_letter_jobs(5).unwrap();
    assert_eq!(dead.len(), 2);
    assert!(
        dead.iter()
            .all(|job| job.attempts == asrv_storage::MAX_TOTAL_ATTEMPTS
                && job.error == JobErrorClass::Transient)
    );
    now += 1000;
    assert!(
        storage
            .lease_configured_job(now, LEASE, true, true)
            .unwrap()
            .is_none()
    );
}

pub fn extend_job_lease_rejects_invalid_durations(factory: Factory) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    enqueue(storage.as_ref(), 3);
    let lease = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    for (now, duration) in [
        (101, Duration::ZERO),
        (101, Duration::from_millis(500)),
        (101, Duration::from_millis(1500)),
        (101, Duration::from_secs(u64::MAX)),
        (101, Duration::from_secs(i64::MAX as u64)),
        (i64::MAX - 1, Duration::from_secs(60)),
    ] {
        let error = storage
            .extend_job_lease(&lease, now, duration)
            .expect_err("invalid lease duration must be rejected");
        assert!(
            error.is::<asrv_storage::LeaseDurationError>(),
            "{duration:?}: {error}"
        );
    }
    // Rejected extensions leave the original lease untouched.
    assert!(storage.lease_next_job(109, LEASE).unwrap().is_none());
    assert!(storage.lease_next_job(110, LEASE).unwrap().is_some());
}

/// Rows only older versions could write, seeded through each backend's raw driver.
pub fn normalizes_seeded_legacy_rows_identically(factory: Factory, raw: crate::RawJobs) {
    let data = tempdir().unwrap();
    let storage = factory(&data);
    let ceiling = i64::from(asrv_storage::MAX_TOTAL_ATTEMPTS);
    let (vmem, hygiene) = (asrv_storage::VMEM_ENRICH, asrv_storage::AMEM_HYGIENE);
    (raw.seed)(
        &data,
        &[
            crate::LegacyRow {
                key: "queued-above",
                kind: vmem,
                state: "queued",
                attempts: ceiling + 1,
                max_attempts: 90,
                leased_until: None,
            },
            crate::LegacyRow {
                key: "dead-unclassified",
                kind: vmem,
                state: "dead_letter",
                attempts: 3,
                max_attempts: 3,
                leased_until: None,
            },
            crate::LegacyRow {
                key: "failed-at",
                kind: hygiene,
                state: "failed",
                attempts: ceiling,
                max_attempts: ceiling,
                leased_until: None,
            },
            crate::LegacyRow {
                key: "held",
                kind: vmem,
                state: "leased",
                attempts: ceiling,
                max_attempts: 90,
                leased_until: Some(500),
            },
            crate::LegacyRow {
                key: "embed",
                kind: "embed_batch",
                state: "queued",
                attempts: ceiling + 10,
                max_attempts: 90,
                leased_until: None,
            },
        ],
    );
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 4);
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 0);
    let row = |key| (raw.read)(&data, key);
    let transient = Some("transient".to_owned());
    let dead = |attempts| {
        (
            "dead_letter".to_owned(),
            attempts,
            attempts,
            transient.clone(),
        )
    };
    assert_eq!(row("queued-above"), dead(ceiling + 1));
    assert_eq!(row("dead-unclassified"), dead(3));
    assert_eq!(row("failed-at"), dead(ceiling));
    // A held lease keeps its state and class; only its budget is clamped.
    assert_eq!(row("held"), ("leased".to_owned(), ceiling, ceiling, None));
    assert_eq!(row("embed"), ("queued".to_owned(), ceiling + 10, 90, None));
}

pub fn finishes_report_the_committed_outcome(factory: Factory) {
    use asrv_storage::{
        EmbeddingNamespace, EmbeddingOutcome, EmbeddingResult, EmbeddingStage, ItemKey, ItemScope,
        JobFinish,
    };

    let data = tempdir().unwrap();
    let storage = factory(&data);
    for stem in ["a", "b"] {
        let key = ItemKey {
            scope: ItemScope::Vmem,
            scope_id: "vault".into(),
            item_id: stem.into(),
        };
        seed_vmem(storage.as_ref(), &key, &stem.repeat(64), stem);
    }
    let namespace = EmbeddingNamespace {
        model: "fixture-model",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let finish = |lease: &asrv_storage::JobLease, now| {
        let candidates = storage.embedding_candidates(&stage, 1).unwrap();
        let results: Vec<_> = candidates
            .iter()
            .map(|item| EmbeddingResult {
                item,
                outcome: EmbeddingOutcome::Written {
                    values: &[1.0, 0.0],
                    upstream_model: "emb-fixture",
                },
            })
            .collect();
        storage
            .finish_embedding_batch(lease, &namespace, &results, now)
            .unwrap()
    };
    let first = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    assert_eq!(finish(&first, 101), JobFinish::Requeued);
    // The superseded attempt writes nothing.
    assert_eq!(finish(&first, 102), JobFinish::LeaseLost);
    let second = storage.lease_next_job(102, LEASE).unwrap().unwrap();
    assert_eq!(finish(&second, 103), JobFinish::Completed);

    let stale = asrv_storage::JobLease {
        id: second.id,
        kind: asrv_storage::VMEM_ENRICH.into(),
        attempt: second.attempt,
    };
    assert_eq!(
        storage.finish_vmem_enrichment(&stale, &[], 104).unwrap(),
        JobFinish::LeaseLost
    );
    let stale = asrv_storage::JobLease {
        kind: asrv_storage::AMEM_HYGIENE.into(),
        ..stale
    };
    assert_eq!(
        storage.finish_amem_hygiene(&stale, &[], 104).unwrap(),
        JobFinish::LeaseLost
    );
}

fn dead_letter(storage: &dyn StorageBackend, key: &str, error: JobErrorClass, now: i64) -> i64 {
    let id = storage
        .enqueue_job(
            NewJob {
                dedupe_key: key,
                kind: "fixture",
                max_attempts: 1,
            },
            now,
        )
        .unwrap();
    let lease = storage.lease_next_job(now, LEASE).unwrap().unwrap();
    assert_eq!(lease.id, id);
    assert!(storage.fail_job(&lease, now, error).unwrap());
    id
}

pub fn dead_letters_report_reasons_and_retry_keeps_the_lease_fence(factory: Factory) {
    use asrv_storage::JobRetry;

    let data = tempdir().unwrap();
    let storage = factory(&data);
    let exhausted = dead_letter(storage.as_ref(), "exhausted", JobErrorClass::Transient, 100);
    let terminal = dead_letter(
        storage.as_ref(),
        "terminal",
        JobErrorClass::EmbeddingConfig,
        101,
    );
    let dead = storage.list_dead_letter_jobs(10).unwrap();
    let reasons: Vec<_> = dead.iter().map(|job| (job.id, job.reason())).collect();
    assert_eq!(
        reasons,
        [
            (exhausted, asrv_storage::RETRY_EXHAUSTED),
            (terminal, "embedding_config")
        ]
    );
    assert_eq!(
        storage.dead_letter_classes().unwrap(),
        [
            (JobErrorClass::EmbeddingConfig, true, 1),
            (JobErrorClass::Transient, true, 1)
        ]
    );

    let stale = asrv_storage::JobLease {
        id: exhausted,
        kind: "fixture".into(),
        attempt: 1,
    };
    assert_eq!(
        storage.retry_dead_letter_job(exhausted, 200).unwrap(),
        JobRetry::Requeued
    );
    assert_eq!(
        storage.retry_dead_letter_job(exhausted, 200).unwrap(),
        JobRetry::NotDeadLetter
    );
    assert_eq!(
        storage.retry_dead_letter_job(i64::MAX, 200).unwrap(),
        JobRetry::NotDeadLetter
    );
    assert_eq!(
        storage.dead_letter_classes().unwrap(),
        [(JobErrorClass::EmbeddingConfig, true, 1)]
    );
    let retried = storage.lease_next_job(200, LEASE).unwrap().unwrap();
    assert_eq!((retried.id, retried.attempt), (exhausted, 2));
    // The pre-retry attempt number stays fenced.
    assert!(!storage.complete_job(&stale, 201).unwrap());
    assert!(storage.complete_job(&retried, 201).unwrap());

    // Enrichment jobs never pass the total attempt ceiling.
    let ceiling = legacy(storage.as_ref(), "ceiling", asrv_storage::VMEM_ENRICH);
    assert_eq!(storage.normalize_retry_budgets().unwrap(), 1);
    let mut now = 1000;
    for _ in 0..asrv_storage::MAX_TOTAL_ATTEMPTS {
        now += 1000;
        let lease = storage
            .lease_configured_job(now, LEASE, true, false)
            .unwrap()
            .unwrap();
        storage
            .fail_job(&lease, now, JobErrorClass::Transient)
            .unwrap();
    }
    let dead = storage.list_dead_letter_jobs(10).unwrap();
    let job = dead.iter().find(|job| job.id == ceiling).unwrap();
    assert_eq!(job.reason(), asrv_storage::RETRY_EXHAUSTED);
    assert_eq!(
        storage.retry_dead_letter_job(ceiling, now).unwrap(),
        JobRetry::CeilingReached
    );
}

pub fn summarizes_llm_usage_since_a_time(factory: Factory) {
    use asrv_storage::{LlmTaskClass, LlmUsage, LlmUsageStatus, UsageSummary};

    let data = tempdir().unwrap();
    let storage = factory(&data);
    let job_id = enqueue(storage.as_ref(), 1);
    let usage = |provider: &str, status, recorded_at, prompt, completion| LlmUsage {
        job_id,
        task_class: LlmTaskClass::VmemEnrich,
        provider: provider.into(),
        model: "model-1".into(),
        prompt_tokens: prompt,
        completion_tokens: completion,
        latency_ms: 5,
        recorded_at,
        status,
    };
    for entry in [
        usage(
            "local",
            LlmUsageStatus::Generated,
            Some(99),
            Some(500),
            Some(500),
        ),
        usage(
            "local",
            LlmUsageStatus::Generated,
            Some(100),
            Some(7),
            Some(3),
        ),
        usage("local", LlmUsageStatus::Generated, Some(150), None, Some(2)),
        usage(
            "local",
            LlmUsageStatus::ProviderError,
            Some(160),
            None,
            None,
        ),
        usage(
            "batch",
            LlmUsageStatus::Generated,
            Some(170),
            Some(1),
            Some(1),
        ),
        usage(
            "local",
            LlmUsageStatus::Generated,
            None,
            Some(900),
            Some(900),
        ),
    ] {
        storage.record_llm_usage(&entry).unwrap();
    }
    let row = |provider: &str, status, calls, prompt_tokens, completion_tokens| UsageSummary {
        provider: provider.into(),
        model: "model-1".into(),
        task_class: LlmTaskClass::VmemEnrich,
        status,
        calls,
        prompt_tokens,
        completion_tokens,
    };
    assert_eq!(
        storage.llm_usage_summary(100).unwrap(),
        [
            row("batch", LlmUsageStatus::Generated, 1, 1, 1),
            row("local", LlmUsageStatus::Generated, 2, 7, 5),
            row("local", LlmUsageStatus::ProviderError, 1, 0, 0),
        ]
    );
    assert!(storage.llm_usage_summary(171).unwrap().is_empty());
}

pub fn reports_embedding_coverage_per_namespace(factory: Factory) {
    use asrv_storage::{
        EmbeddingNamespace, EmbeddingOutcome, EmbeddingResult, EmbeddingStage, ItemKey, ItemScope,
    };

    let data = tempdir().unwrap();
    let storage = factory(&data);
    assert!(storage.embedding_coverage().unwrap().is_empty());
    for stem in ["a", "b"] {
        let key = ItemKey {
            scope: ItemScope::Vmem,
            scope_id: "vault".into(),
            item_id: stem.into(),
        };
        seed_vmem(storage.as_ref(), &key, &stem.repeat(64), stem);
    }
    let namespace = EmbeddingNamespace {
        model: "fixture-model",
        version: "1",
        dimensions: 2,
    };
    let stage = EmbeddingStage::new("fixture".into(), &namespace, true);
    storage.stage_embedding(&stage, 100).unwrap();
    let [coverage] = storage.embedding_coverage().unwrap().try_into().unwrap();
    assert_eq!(coverage.namespace_id, stage.namespace_id);
    assert_eq!(coverage.provider, "fixture");
    assert!(coverage.on_prem && !coverage.active);
    assert_eq!(coverage.job_state, "queued");
    assert_eq!((coverage.progress.written, coverage.remaining), (0, 2));

    let lease = storage.lease_next_job(100, LEASE).unwrap().unwrap();
    let candidates = storage.embedding_candidates(&stage, 1).unwrap();
    let results: Vec<_> = candidates
        .iter()
        .map(|item| EmbeddingResult {
            item,
            outcome: EmbeddingOutcome::Written {
                values: &[1.0, 0.0],
                upstream_model: "emb-fixture",
            },
        })
        .collect();
    storage
        .finish_embedding_batch(&lease, &namespace, &results, 100)
        .unwrap();
    let [coverage] = storage.embedding_coverage().unwrap().try_into().unwrap();
    assert_eq!((coverage.progress.written, coverage.remaining), (1, 1));
}

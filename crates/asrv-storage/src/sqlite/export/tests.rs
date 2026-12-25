use std::time::Duration;

use tempfile::TempDir;

use rusqlite::Connection;
use sha2::{Digest, Sha256};

use crate::migrate::*;
use crate::*;
use crate::{postgres::import, sqlite::export};

const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const LEASE: Duration = Duration::from_secs(30);
const AMEM_ID: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const OTHER_ID: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn temp_schema(data: &TempDir) -> String {
    format!(
        "asrv_migrate_{}",
        &format!(
            "{:x}",
            Sha256::digest(data.path().as_os_str().as_encoded_bytes())
        )[..20]
    )
}

fn namespace() -> EmbeddingNamespace<'static> {
    EmbeddingNamespace {
        model: "fixture-embed",
        version: "1",
        dimensions: 2,
    }
}

fn seed(data: &TempDir) -> SqliteStorageBackend {
    let storage = SqliteStorageBackend::open(data.path()).unwrap();
    assert_eq!(storage.ping().unwrap(), SQLITE_SCHEMA);
    let key = |scope, scope_id: &str, item_id: &str| ItemKey {
        scope,
        scope_id: scope_id.into(),
        item_id: item_id.into(),
    };
    let note = key(ItemScope::Vmem, "vault", "legacy");
    let forgotten = key(ItemScope::Vmem, "vault", "gone");
    let a = key(ItemScope::Amem, "project", AMEM_ID);
    let b = key(ItemScope::Amem, "project", OTHER_ID);
    let item = |key, body| IndexItem {
        key,
        machine_id: "fixture",
        session_id: Some("fixture-session"),
        content_sha256: HASH,
        body,
        privacy_tier: PrivacyTier::Standard,
    };
    storage
        .ingest_vmem(
            VmemIngest {
                machine_id: "fixture",
                vault_id: "vault",
                revision: 1,
                fingerprint: [7; 32],
                items: &[
                    item(&note, "사업단은 archive"),
                    item(&forgotten, "old evidence"),
                ],
                manifest: None,
                remove: &[],
            },
            100,
        )
        .unwrap();
    storage
        .take_over_vault("vault", "new-machine", 101)
        .unwrap();
    storage
        .delete_indexed(&IndexDelete {
            target: ProposalTarget::Vmem,
            scope: "vault".into(),
            item_id: Some("gone".into()),
        })
        .unwrap();
    storage
        .ingest_amem_notes(
            &[item(&a, "fixture evidence"), item(&b, "fixture evidence")],
            &[
                crate::AmemNote {
                    authored_at: "2026-01-01T00:00:00Z",
                    kind: Some("fail"),
                    task: Some("task-1"),
                },
                crate::AmemNote {
                    authored_at: "2026-01-02T00:00:00Z",
                    kind: Some("decision"),
                    task: None,
                },
            ],
            102,
        )
        .unwrap();
    storage.begin_amem_reconcile("fixture", "project").unwrap();
    let ns = namespace();
    let stage = EmbeddingStage::new("fixture".into(), &ns, true);
    storage.stage_embedding(&stage, 103).unwrap();
    let lease = storage.lease_next_job(103, LEASE).unwrap().unwrap();
    let candidates = storage.embedding_candidates(&stage, 30).unwrap();
    let results = candidates
        .iter()
        .map(|item| EmbeddingResult {
            item,
            outcome: EmbeddingOutcome::Written {
                values: &[0.6, 0.8],
                upstream_model: "fixture-embed",
            },
        })
        .collect::<Vec<_>>();
    storage
        .finish_embedding_batch(&lease, &ns, &results, 103)
        .unwrap();
    storage.switch_embedding(&stage.namespace_id).unwrap();
    storage
        .queue_vmem_enrichment(
            &VmemEnrichmentRecipe {
                fingerprint: "fixture",
            },
            104,
        )
        .unwrap();
    storage.scan_amem_hygiene("fixture", 0, 105).unwrap();
    storage
        .insert_proposal(&NewProposal {
            privacy_tier: None,
            target: ProposalTarget::Vmem,
            scope: "vault".into(),
            kind: ProposalKind::Summary,
            producer: ProposalProducer {
                provider: "fixture".into(),
                model: "model-1".into(),
                version: "1".into(),
                prompt_sha256: HASH.into(),
                created_at: "2026-12-05T00:00:00Z".into(),
            },
            source_refs: vec![ProposalSourceRef {
                kind: ProposalTarget::Vmem,
                id: "legacy".into(),
                sha256: HASH.into(),
            }],
            expected_sha: Some(HASH.into()),
            entry_id: None,
            payload: serde_json::json!({"text":"fixture summary"}),
            uncertainty: None,
            competing_interpretations: vec![],
        })
        .unwrap();
    let usage_job = storage
        .enqueue_job(
            NewJob {
                dedupe_key: "usage",
                kind: "fixture",
                max_attempts: 1,
            },
            106,
        )
        .unwrap();
    storage
        .record_llm_usage(&LlmUsage {
            job_id: usage_job,
            task_class: LlmTaskClass::DistillSession,
            provider: "fixture".into(),
            model: "model-1".into(),
            prompt_tokens: Some(3),
            completion_tokens: Some(4),
            latency_ms: 5,
            recorded_at: Some(105),
            status: LlmUsageStatus::Generated,
        })
        .unwrap();
    let pre_vector = EmbeddingStage::new(
        "fixture".into(),
        &EmbeddingNamespace {
            version: "2",
            ..namespace()
        },
        true,
    );
    storage.stage_embedding(&pre_vector, 107).unwrap();
    let pending_note = key(ItemScope::Vmem, "vault", "pending");
    storage
        .ingest_vmem(
            VmemIngest {
                machine_id: "new-machine",
                vault_id: "vault",
                revision: 1,
                fingerprint: [8; 32],
                items: &[item_for_machine(&pending_note, "new-machine")],
                manifest: None,
                remove: &[],
            },
            108,
        )
        .unwrap();
    // Model the nullable metadata left by a pre-provenance release.
    Connection::open(data.path().join("server.db"))
        .unwrap()
        .execute(
            "UPDATE vector_deltas SET created_at=NULL,upstream_model=NULL WHERE stem='legacy'",
            [],
        )
        .unwrap();
    storage
        .ingest_arev(
            &crate::ArevIngest {
                machine_id: "fixture",
                project_id: "example/demo",
                source: "arev:example/demo",
                reviews: &[crate::ArevReview {
                    packet_id: "pkt-1",
                    head_sha: "1111111111111111111111111111111111111111",
                    record_id: "rec-1",
                    pr: Some(7),
                    verdict: "approved",
                    at: "2026-12-01T00:01:00.000Z",
                    content_sha256: HASH,
                    row: "{}",
                }],
                resolutions: &[crate::ArevResolution {
                    finding_id: "bugs:fixture",
                    head_sha: "1111111111111111111111111111111111111111",
                    at: "2026-12-01T00:02:00.000Z",
                    disposition: "fixed",
                    pr: None,
                    content_sha256: HASH,
                    row: "{}",
                }],
                cursor: Some(crate::ArevCursorAdvance {
                    expected: None,
                    next: "cursor-1",
                }),
            },
            109,
        )
        .unwrap();
    storage
        .ingest_adec(
            &crate::AdecIngest {
                machine_id: "fixture",
                project_id: "example/demo",
                source: "adec:example/demo",
                proposals: &[crate::AdecProposal {
                    shadow_id: "11111111111111111111111111111111",
                    kind: "decision",
                    at: "2026-11-30T10:00:00.000Z",
                    pii: None,
                    subject_id: "review-needed",
                    choice: Some("yes"),
                    effort: None,
                    margin: "0.4",
                    abstain: Some(false),
                    fallback_applied: None,
                    legacy_sha256: &[],
                    content_sha256: HASH,
                    row: "{}",
                }],
                outcomes: &[crate::AdecOutcome {
                    shadow_id: "11111111111111111111111111111111",
                    at: "2026-12-01T09:00:00.000Z",
                    label: "accepted",
                    legacy_sha256: &[],
                    content_sha256: HASH,
                }],
                cursor: Some(crate::AdecCursorAdvance {
                    expected: None,
                    next: "cursor-1",
                }),
            },
            110,
        )
        .unwrap();
    let transferred_study = "33333333-3333-4333-8333-333333333333";
    for (study_id, source) in [
        ("fd755a3f-7f3a-4617-bf88-4cef7affdec6", "ares-dir:fixture"),
        (transferred_study, "ares-dir:transfer"),
    ] {
        storage
            .ingest_ares(
                &crate::AresSnapshot {
                    machine_id: "fixture",
                    study_id,
                    rows: &[crate::AresRow {
                        row_type: "study",
                        row_key: study_id,
                        private: false,
                        content_sha256: HASH,
                        row: "{}",
                    }],
                    cursor: crate::AresCursorAdvance {
                        source,
                        expected: None,
                        next: concat!(
                            "v1:1:",
                            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        ),
                        revision: 0,
                    },
                },
                111,
            )
            .unwrap();
    }
    storage
        .take_over_study(transferred_study, "other", 112)
        .unwrap();
    storage.mark_room_store(113).unwrap();
    storage
        .ingest_ahub(
            &crate::AhubIngest {
                losses: &[crate::AhubLoss {
                    epoch: "59e49638dfc77f63dfffdd05cbdd1119".into(),
                    from: 11,
                    to: 50,
                }],
                machine_id: "fixture",
                project_id: "local:fixture",
                source: "ahub:local:fixture",
                events: &[crate::AhubEvent {
                    epoch: "59e49638dfc77f63dfffdd05cbdd1119",
                    offset: 0,
                    at: "2026-12-11T00:00:00.000Z",
                    kind: "task",
                    task_id: Some(7),
                    turn_id: None,
                    pii: true,
                    private: false,
                    legacy_sha256: &[],
                    content_sha256: HASH,
                    row: "{}",
                }],
                cursor: Some(crate::AhubCursorAdvance {
                    expected: None,
                    next: "cursor",
                }),
            },
            114,
        )
        .unwrap();
    storage
        .ingest_ahub_executions(
            &crate::AhubExecutionIngest {
                machine_id: "fixture",
                project_id: "local:fixture",
                rows: &[crate::AhubExecution {
                    epoch: "59e49638dfc77f63dfffdd05cbdd1119",
                    offset: 0,
                    attempt_sha256: HASH,
                    content_sha256: HASH,
                    row: "{}",
                }],
                cursor: Some(crate::AhubCursorAdvance {
                    expected: None,
                    next: "cursor",
                }),
            },
            115,
        )
        .unwrap();
    storage
}

fn seed_skill_candidate_for_export(data: &TempDir, storage: &SqliteStorageBackend) {
    storage
        .ingest_arev(
            &crate::ArevIngest {
                machine_id: "fixture",
                project_id: "example/demo",
                source: "arev:example/demo",
                reviews: &[
                    crate::ArevReview {
                        packet_id: "pkt-2",
                        head_sha: "2222222222222222222222222222222222222222",
                        record_id: "rec-2",
                        pr: Some(8),
                        verdict: "approved",
                        at: "2026-12-02T00:01:00.000Z",
                        content_sha256: HASH,
                        row: "{}",
                    },
                    crate::ArevReview {
                        packet_id: "pkt-3",
                        head_sha: "3333333333333333333333333333333333333333",
                        record_id: "rec-3",
                        pr: Some(9),
                        verdict: "approved",
                        at: "2026-12-03T00:01:00.000Z",
                        content_sha256: HASH,
                        row: "{}",
                    },
                ],
                resolutions: &[],
                cursor: None,
            },
            100,
        )
        .unwrap();
    let connection = Connection::open(data.path().join("server.db")).unwrap();
    for packet in ["pkt-1", "pkt-2", "pkt-3"] {
        assert!(connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM arev_reviews WHERE project_id='example/demo' AND packet_id=?1 AND content_sha256=?2)",
                rusqlite::params![packet, HASH],
                |row| row.get::<_, bool>(0),
            )
            .unwrap());
    }
    let group_scopes = vec![LineageScope::parse("project:example/demo").unwrap()];
    let group_sha256 = skill_candidate_group_sha256(&group_scopes);
    let recipe = "d".repeat(64);
    let seed_ref = "review:pkt-1".to_owned();
    let job = NewSkillCandidateJob {
        dedupe_key: "skill-candidate-export-fixture".into(),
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
    let sources = [
        ("pkt-1", "bugs:fixture", 7),
        ("pkt-2", "bugs:fixture-two", 8),
        ("pkt-3", "bugs:fixture-three", 9),
    ]
    .into_iter()
    .map(|(packet, finding, pr)| SkillCandidateSource {
        kind: SkillCandidateSourceKind::Arev,
        reference: format!("review:{packet}"),
        finding_id: Some(finding.into()),
        project: "example/demo".into(),
        content_sha256: HASH.into(),
        episode_id: format!("example/demo:{packet}:{finding}"),
        task: None,
        pr: Some(pr),
    })
    .collect();
    let candidate = NewSkillCandidate {
        group_scopes,
        group_sha256,
        seed_ref,
        recipe,
        kind: SkillCandidateKind::Skill,
        draft: "Observed 2026-12-03. Recheck the next blocking review.".into(),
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
            .finish_skill_candidate_job(&lease, Some(&candidate), 101)
            .unwrap(),
        JobFinish::Completed
    );
}

#[test]
fn skill_candidate_export_fixture_seeds_job_and_readable_candidate() {
    let data = tempfile::tempdir().unwrap();
    let storage = seed(&data);
    seed_skill_candidate_for_export(&data, &storage);

    let connection = Connection::open(data.path().join("server.db")).unwrap();
    assert_eq!(
        connection
            .query_row("SELECT count(*) FROM skill_candidate_jobs", [], |row| row
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
    let candidates = storage.list_skill_candidates(10).unwrap();
    assert_eq!(candidates.len(), 1);
    assert_eq!(candidates[0].sources.len(), 3);
}

fn item_for_machine<'a>(key: &'a ItemKey, machine_id: &'a str) -> IndexItem<'a> {
    IndexItem {
        key,
        machine_id,
        session_id: None,
        content_sha256: HASH,
        body: "fixture pending",
        privacy_tier: PrivacyTier::Standard,
    }
}

fn query() -> ProposalQuery {
    ProposalQuery {
        target: ProposalTarget::Vmem,
        scope: "vault".into(),
        status: ProposalStatus::Pending,
        after_id: 0,
        limit: 10,
    }
}

#[test]
fn copies_canonical_rows_and_matches_read_apis() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let sqlite = seed(&data);
    seed_skill_candidate_for_export(&data, &sqlite);
    let descriptor_hash = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
    sqlite
        .put_arev_descriptor_vectors(
            &namespace(),
            &[ArevDescriptorVector {
                descriptor_sha256: descriptor_hash.into(),
                vector: vec![0.6, 0.8],
            }],
        )
        .unwrap();
    assert!(
        sqlite
            .ingest_capture(
                &CaptureSession {
                    machine_id: "fixture".into(),
                    project: "project".into(),
                    session: HASH.into(),
                    rows: vec![CaptureRow {
                        id: "b".repeat(64),
                        sha256: HASH.into(),
                        privacy_tier: ProposalPrivacyTier::Private,
                        text: "Synthetic capture for storage migration.".into(),
                        paths: vec![],
                    }],
                },
                109,
            )
            .unwrap()
    );
    let source = data.path().join("server.db");
    let schema = temp_schema(&data);
    let preview = migrate_impl(&source, &url, None, &schema, MigrationMode::DryRun, || {}).unwrap();
    assert!(!preview.cutover_ready);
    assert!(!import::target_schema_exists(&url, &schema).unwrap());

    let report = migrate_impl(&source, &url, None, &schema, MigrationMode::Confirm, || {}).unwrap();
    assert!(report.cutover_ready);
    assert_eq!(preview.tables, report.tables);
    assert_eq!(report.skipped_stages.count, 1);
    assert_eq!(
        report.skipped_stages.namespace_ids,
        [EmbeddingNamespace {
            version: "2",
            ..namespace()
        }
        .id()]
    );
    for table in &report.tables {
        assert!(table.rows > 0, "expected fixture rows for {}", table.table);
    }

    let mut client = ::postgres::Client::connect(&url, ::postgres::NoTls).unwrap();
    let notes: Vec<(Option<String>, Option<String>)> = client
        .query(
            &format!(
                "SELECT note_kind,note_task FROM \"{schema}\".items WHERE kind='amem' ORDER BY item_id"
            ),
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        notes,
        [
            (Some("fail".into()), Some("task-1".into())),
            (Some("decision".into()), None)
        ]
    );
    let postgres = PostgresStorageBackend::connect(&url, &schema).unwrap();
    assert_eq!(
        sqlite.ahub_losses("local:fixture").unwrap(),
        postgres.ahub_losses("local:fixture").unwrap()
    );
    assert_eq!(
        serde_json::to_value(sqlite.list_skill_candidates(10).unwrap()).unwrap(),
        serde_json::to_value(postgres.list_skill_candidates(10).unwrap()).unwrap()
    );
    assert_eq!(
        sqlite
            .arev_descriptor_vectors(&namespace(), &[descriptor_hash.into()])
            .unwrap()[0]
            .vector,
        postgres
            .arev_descriptor_vectors(&namespace(), &[descriptor_hash.into()])
            .unwrap()[0]
            .vector
    );
    assert!(sqlite.room_store_marked().unwrap());
    assert!(postgres.room_store_marked().unwrap());
    assert_eq!(
        sqlite.vmem_hashes("vault").unwrap(),
        postgres.vmem_hashes("vault").unwrap()
    );
    for phrase in ["archive", "사업단", "사업단 archive"] {
        let keys = |db: &dyn StorageBackend| {
            db.lexical_search(phrase, SearchFilter::default(), 10)
                .unwrap()
                .into_iter()
                .map(|hit| hit.key)
                .collect::<Vec<_>>()
        };
        assert_eq!(keys(&sqlite), keys(&postgres));
        assert_eq!(keys(&postgres).len(), 1);
    }
    let ns = namespace();
    let a = sqlite.enrichment_delta("vault", &ns.id(), 0, 10).unwrap();
    let b = postgres.enrichment_delta("vault", &ns.id(), 0, 10).unwrap();
    assert_eq!(a.len(), b.len());
    assert_eq!(b[0].bytes, a[0].bytes);
    assert_eq!(b[0].created_at, None);
    assert_eq!(b[0].upstream_model, None);
    let a = sqlite.list_proposals(&query()).unwrap().items;
    let b = postgres.list_proposals(&query()).unwrap().items;
    assert_eq!(
        serde_json::to_value(a).unwrap(),
        serde_json::to_value(b).unwrap()
    );
    let graph = |db: &dyn StorageBackend| {
        let LineageLookup::Found(graph) = db.lineage("vault:vault:legacy", &[], &[]).unwrap()
        else {
            panic!("missing lineage");
        };
        serde_json::to_value(graph).unwrap()
    };
    assert_eq!(graph(&sqlite), graph(&postgres));
    assert!(matches!(
        migrate_impl(&source, &url, None, &schema, MigrationMode::Confirm, || {}),
        Err(MigrationError::TargetNotEmpty)
    ));
}

#[test]
fn refuses_wrong_schema_and_oversized_namespaces_before_connecting() {
    let data = tempfile::tempdir().unwrap();
    let source = data.path().join("server.db");
    Connection::open(&source).unwrap();
    assert!(matches!(
        migrate_storage(&source, "invalid", None, MigrationMode::DryRun),
        Err(MigrationError::SourceSchema(0))
    ));
    let storage = SqliteStorageBackend::open(data.path()).unwrap();
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "fixture".into(),
        item_id: "item".into(),
    };
    storage
        .upsert_items(&[item_for_machine(&key, "fixture")])
        .unwrap();
    let mut values = vec![0.0; 16001];
    values[0] = 1.0;
    storage
        .put_vectors(
            &EmbeddingNamespace {
                dimensions: values.len(),
                ..namespace()
            },
            &[ItemVector {
                key: &key,
                expected_sha256: HASH,
                values: &values,
            }],
        )
        .unwrap();
    assert!(matches!(
        migrate_storage(&source, "invalid", None, MigrationMode::DryRun),
        Err(MigrationError::OversizedNamespace)
    ));
}

#[test]
fn source_update_rolls_back_target_copy() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let source = data.path().join("server.db");
    let sqlite = seed(&data);
    let schema = temp_schema(&data);
    let result = migrate_impl(&source, &url, None, &schema, MigrationMode::Confirm, || {
        sqlite
            .upsert_machine(MachineMeta {
                machine_id: "concurrent",
                last_seen_at: 200,
            })
            .unwrap();
    });
    assert!(matches!(result, Err(MigrationError::SourceChanged)));
    import::check_empty(&url, &schema, None).unwrap();
}

#[test]
fn upgrades_pre_snapshot_route_evidence_at_revision_zero() {
    let data = tempfile::tempdir().unwrap();
    let epoch = "a".repeat(32);
    let id = "1".repeat(32);
    let seed = format!(
        r#"
        INSERT INTO ahub_events (project_id,epoch,byte_offset,machine_id,at,kind,task_id,
            pii,private,content_sha256,"row",ingested_at)
        VALUES ('demo','{epoch}',10,'fixture','now','task',1,0,0,'{HASH}','{{}}',1),
               ('demo','{epoch}',20,'fixture','now','route',1,0,0,'{HASH}','{{"adecId":"{id}"}}',1);
        INSERT INTO ahub_losses VALUES ('demo','fixture','{epoch}',1,5);
        INSERT INTO adec_shadow_rows (project_id,machine_id,shadow_id,kind,proposal_sha256,
            outcome_label,outcome_sha256,ingested_at)
        VALUES ('demo','fixture','{id}','route','{HASH}','failed','{HASH}',1);
    "#
    );
    let verify = |db: &dyn StorageBackend| {
        assert_eq!(db.adec_dataset_window("demo").unwrap(), (0, 0));
        let snapshot = DatasetSnapshot {
            project: "demo",
            revision: 0,
        };
        let task = AhubTaskKey {
            machine: "fixture".into(),
            epoch: epoch.clone(),
            task_id: 1,
        };
        assert_eq!(db.ahub_route_page(snapshot, None, 1).unwrap()[0].offset, 20);
        assert_eq!(
            db.ahub_task_page(snapshot, &task, -1, 1).unwrap()[0].offset,
            10
        );
        assert_eq!(db.ahub_loss_end(snapshot, "fixture", &epoch).unwrap(), 5);
        let shadow = db
            .adec_shadow_at(snapshot, "fixture", &id)
            .unwrap()
            .unwrap();
        assert_eq!(shadow.outcome_label.as_deref(), Some("failed"));
        // The execution table arrives empty and usable, beside the rows of the older schema.
        let evidence = crate::AhubExecutionIngest {
            machine_id: "fixture",
            project_id: "demo",
            rows: &[crate::AhubExecution {
                epoch: &epoch,
                offset: 10,
                attempt_sha256: HASH,
                content_sha256: HASH,
                row: "{}",
            }],
            cursor: None,
        };
        let report = db.ingest_ahub_executions(&evidence, 1).unwrap();
        assert_eq!(report.uploaded, 1);
    };
    let source = data.path().join("server.db");
    let old = asrv_index::open_with_migrations(&source, &crate::sqlite::MIGRATIONS[..29]).unwrap();
    old.execute_batch(&seed).unwrap();
    drop(old);
    verify(&SqliteStorageBackend::open(data.path()).unwrap());

    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let schema = temp_schema(&data);
    let mut old = crate::postgres::inspect_target(&url, &schema, None).unwrap();
    old.batch_execute(&format!(
        "CREATE SCHEMA {schema};
        CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;
        CREATE TABLE schema_version(version INTEGER NOT NULL);
        INSERT INTO schema_version VALUES (21);"
    ))
    .unwrap();
    for migration in &crate::postgres::MIGRATIONS[..21] {
        old.batch_execute(migration).unwrap();
    }
    old.batch_execute(&seed).unwrap();
    drop(old);
    verify(&PostgresStorageBackend::connect(&url, &schema).unwrap());
}

#[test]
fn migrates_schema_13_without_inventing_a_ledger_timestamp() {
    let data = tempfile::tempdir().unwrap();
    let source = data.path().join("server.db");
    let fixture =
        asrv_index::open_with_migrations(&source, &crate::sqlite::MIGRATIONS[..13]).unwrap();
    fixture
        .execute_batch(
            "INSERT INTO jobs (id,dedupe_key,kind,state,available_at,max_attempts)
             VALUES (1,'usage','fixture','completed',106,1);
             INSERT INTO llm_usage_log
                 (job_id,task_class,provider,model,prompt_tokens,completion_tokens,latency_ms,status)
             VALUES (1,'distill_session','fixture','model-1',3,4,5,'generated');",
        )
        .unwrap();
    drop(fixture);
    export::with_snapshot(&source, |snapshot| {
        let mut usage_rows = 0;
        for projection in snapshot.projections() {
            snapshot.read_rows(&projection, |cells| {
                if projection.table.name == "llm_usage" {
                    usage_rows += 1;
                    assert!(matches!(cells.last(), Some(Cell::Null)));
                }
                Ok(())
            })?;
        }
        assert_eq!(usage_rows, 1);
        Ok(())
    })
    .unwrap();

    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let schema = temp_schema(&data);
    let report = migrate_impl(&source, &url, None, &schema, MigrationMode::Confirm, || {}).unwrap();
    assert_eq!(report.source_schema, 13);
    assert!(report.cutover_ready);
    assert!(
        report
            .tables
            .iter()
            .any(|table| table.table == "llm_usage" && table.rows == 1)
    );
    let pg = PostgresStorageBackend::connect(&url, &schema).unwrap();
    assert_eq!(pg.llm_tokens_for_month("fixture", 105).unwrap(), 0);
    let original =
        Connection::open_with_flags(&source, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert_eq!(asrv_index::schema_version(&original).unwrap(), 13);
}

#[test]
fn projects_capture_ares_takeover_and_skill_candidates_at_their_schema_versions() {
    for schema in 19..=SQLITE_SCHEMA as usize {
        let data = tempfile::tempdir().unwrap();
        let path = data.path().join("server.db");
        asrv_index::open_with_migrations(&path, &crate::sqlite::MIGRATIONS[..schema]).unwrap();

        export::with_snapshot(&path, |snapshot| {
            let projections = snapshot.projections();
            let includes = |name| projections.iter().any(|p| p.table.name == name);
            for table in ["distill_jobs", "capture_sources"] {
                assert!(includes(table), "schema {schema}: missing {table}");
            }
            for table in ["ares_links", "ares_cursors"] {
                assert_eq!(includes(table), schema >= 20, "schema {schema}: {table}");
            }
            for table in ["ares_pending_owners", "ares_takeovers"] {
                assert_eq!(includes(table), schema >= 21, "schema {schema}: {table}");
            }
            assert_eq!(includes("ahub_losses"), schema >= 28);
            assert_eq!(includes("ahub_executions"), schema >= 31);
            for table in ["ahub_events", "ahub_cursors"] {
                assert_eq!(includes(table), schema >= 23, "schema {schema}: {table}");
            }
            assert_eq!(
                includes("arev_descriptor_vectors"),
                schema >= 25,
                "schema {schema}: arev_descriptor_vectors"
            );
            for table in ["skill_candidate_jobs", "skill_candidates"] {
                assert_eq!(includes(table), schema >= 27, "schema {schema}: {table}");
            }
            Ok(())
        })
        .unwrap();
    }
}

#[test]
fn rejects_unreleased_ares_schema_19_on_open_and_export() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("server.db");
    let mut migrations = crate::sqlite::MIGRATIONS[..18].to_vec();
    migrations.push(crate::sqlite::ares::SCHEMA);
    asrv_index::open_with_migrations(&path, &migrations).unwrap();

    assert!(SqliteStorageBackend::open(data.path()).is_err());
    assert!(matches!(
        export::with_snapshot(&path, |_| Ok(())),
        Err(MigrationError::UnknownTable)
    ));
    let source = Connection::open(&path).unwrap();
    assert_eq!(asrv_index::schema_version(&source).unwrap(), 19);
}

#[test]
fn refuses_occupied_newer_target_families_for_schema_13() {
    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let data = tempfile::tempdir().unwrap();
    let source = data.path().join("server.db");
    let fixture =
        asrv_index::open_with_migrations(&source, &crate::sqlite::MIGRATIONS[..13]).unwrap();
    fixture
        .execute(
            "INSERT INTO machines (machine_id,last_seen_at) VALUES ('source-machine',1)",
            [],
        )
        .unwrap();
    drop(fixture);

    for (table, seed) in [
        (
            "arev_cursors",
            "INSERT INTO arev_cursors VALUES ('fixture','review','cursor',1)",
        ),
        (
            "adec_cursors",
            "INSERT INTO adec_cursors VALUES ('fixture','decision','cursor',1)",
        ),
        (
            "ahub_cursors",
            "INSERT INTO ahub_cursors VALUES ('fixture','ahub:local:fixture','cursor',1)",
        ),
        (
            "distill_jobs",
            // Isolate the capture table from jobs, which older sources already check.
            // Use the CI database superuser to seed only this fixture row.
            "BEGIN;
             SET LOCAL session_replication_role = replica;
             INSERT INTO distill_jobs (job_id,capture) VALUES (1,NULL);
             COMMIT",
        ),
        (
            "ares_cursors",
            "INSERT INTO ares_cursors VALUES
             ('fixture','study','fd755a3f-7f3a-4617-bf88-4cef7affdec6','cursor',1,1)",
        ),
    ] {
        let target_dir = tempfile::tempdir().unwrap();
        let schema = temp_schema(&target_dir);
        PostgresStorageBackend::connect(&url, &schema).unwrap();
        let mut target = crate::postgres::inspect_target(&url, &schema, None).unwrap();
        target.batch_execute(seed).unwrap();

        for mode in [MigrationMode::DryRun, MigrationMode::Confirm] {
            let result = migrate_impl(&source, &url, None, &schema, mode, || {
                panic!("copied rows into occupied {table}")
            });
            assert!(
                matches!(result, Err(MigrationError::TargetNotEmpty)),
                "{table}: {result:?}"
            );
        }
        let machines: i64 = target
            .query_one("SELECT count(*) FROM machines", &[])
            .unwrap()
            .get(0);
        assert_eq!(machines, 0, "{table}");
    }
}

use super::*;
use crate::{
    LlmTaskClass, LlmUsageStatus, ProposalKind, ProposalProducer, ProposalSourceRef,
    ProposalStatus, ProposalTarget,
};
use serde_json::json;

const SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

#[test]
fn each_historical_schema_upgrades_with_its_seeded_rows() {
    for version in 1..=MIGRATIONS.len() {
        let data = tempfile::tempdir().unwrap();
        let path = data.path().join("server.db");
        let ns = EmbeddingNamespace {
            model: "fixture",
            version: "1",
            dimensions: 2,
        };
        let ns_id = ns.id();
        let key = ItemKey {
            scope: crate::ItemScope::Vmem,
            scope_id: "vault".into(),
            item_id: "note".into(),
        };
        {
            let mut db = asrv_index::open(&path).unwrap();
            asrv_index::migrate(&mut db, &MIGRATIONS[..version]).unwrap();
            db.execute_batch(
                "INSERT INTO machines VALUES ('fixture',1);
                 INSERT INTO cursors VALUES ('fixture','vmem','vault',x'0000000000000007');
                 INSERT INTO jobs(id,dedupe_key,kind,state,available_at,max_attempts)
                   VALUES (1,'embed-fixture','embed_batch','queued',100,3);",
            )
            .unwrap();
            if version >= 2 {
                let mut index = HybridIndex::new(&mut db);
                index
                    .upsert_items(&[IndexItem {
                        key: &key,
                        machine_id: "fixture",
                        session_id: None,
                        content_sha256: SHA,
                        body: "historical note",
                        privacy_tier: crate::PrivacyTier::Standard,
                    }])
                    .unwrap();
                index
                    .put_vectors(
                        &ns,
                        &[ItemVector {
                            key: &key,
                            expected_sha256: SHA,
                            values: &[1.0, 0.0],
                        }],
                    )
                    .unwrap();
            }
            if version >= 3 {
                db.execute(
                    "INSERT INTO embedding_stages VALUES (?1,'fixture',1,1,'fixture-served')",
                    [&ns_id],
                )
                .unwrap();
                db.execute(
                    "INSERT INTO active_embedding_namespace VALUES (1,?1)",
                    [&ns_id],
                )
                .unwrap();
            }
            if version >= 4 {
                db.execute(
                    "INSERT INTO vector_deltas (namespace_id,vault_id,stem,content_sha256)
                    VALUES (?1,'vault','note',?2)",
                    params![ns_id, SHA],
                )
                .unwrap();
                db.execute(
                    "INSERT INTO embedding_pending
                    SELECT ?1,'vmem',id FROM vmem_notes WHERE stem='note'",
                    [&ns_id],
                )
                .unwrap();
                if version == 4 {
                    db.execute("INSERT INTO vmem_tombstones VALUES ('vault','deleted',x'0000000000000006')", []).unwrap();
                }
            }
            if version >= 6 {
                llm::record_usage(
                    &db,
                    &LlmUsage {
                        job_id: 1,
                        task_class: LlmTaskClass::VmemEnrich,
                        provider: "fixture".into(),
                        model: "fixture-served".into(),
                        prompt_tokens: Some(3),
                        completion_tokens: Some(2),
                        latency_ms: 4,
                        status: LlmUsageStatus::Generated,
                    },
                )
                .unwrap();
            }
            if version >= 7 {
                proposals::insert(
                    &mut db,
                    &NewProposal {
                        target: ProposalTarget::Vmem,
                        scope: "vault".into(),
                        kind: ProposalKind::Summary,
                        producer: ProposalProducer {
                            provider: "fixture".into(),
                            model: "fixture-served".into(),
                            version: "1".into(),
                            prompt_sha256: SHA.into(),
                            created_at: "2026-01-02T03:04:05Z".into(),
                        },
                        source_refs: vec![ProposalSourceRef {
                            kind: ProposalTarget::Vmem,
                            id: "note".into(),
                            sha256: SHA.into(),
                        }],
                        expected_sha: Some(SHA.into()),
                        entry_id: None,
                        payload: json!({"text":"historical proposal"}),
                        uncertainty: None,
                        competing_interpretations: vec![],
                    },
                )
                .unwrap();
            }
            if version >= 8 {
                db.execute("INSERT INTO vmem_enrichment_jobs VALUES (1,'recipe','vault','note',?1,'standard')",[SHA]).unwrap();
            }
            if version >= 9 {
                index_maintenance::begin(&mut db, "fixture", "project").unwrap();
            }
        }

        let storage = SqliteStorageBackend::open(data.path()).unwrap();
        assert_eq!(
            storage.ping().unwrap(),
            MIGRATIONS.len() as u32,
            "schema {version}"
        );
        if version >= 2 {
            let LineageLookup::Found(graph) =
                storage.lineage("vault:vault:note", &[], &[]).unwrap()
            else {
                panic!("schema {version}: migrated vmem node missing");
            };
            assert_eq!(graph.nodes.len(), if version >= 7 { 2 } else { 1 });
            assert_eq!(graph.edges.len(), usize::from(version >= 7));
        }
        assert_eq!(
            storage.stats().unwrap().machine_count,
            1,
            "schema {version}"
        );
        assert_eq!(
            storage.get_cursor("fixture", "vmem", "vault").unwrap(),
            Some(7),
            "schema {version}"
        );
        assert_eq!(storage.stats().unwrap().jobs.queued, 1, "schema {version}");
        if version >= 2 {
            let hits = storage
                .lexical_search("historical", SearchFilter::default(), 10)
                .unwrap();
            assert_eq!(hits[0].key, key, "schema {version}");
            let delta = storage.enrichment_delta("vault", &ns_id, 0, 10).unwrap();
            assert_eq!(delta.len(), 1, "schema {version}");
            assert_eq!(delta[0].expected_sha, SHA, "schema {version}");
        }
        if version >= 3 {
            let stage = storage.active_embedding_stage().unwrap().unwrap();
            assert_eq!(
                stage.upstream_model.as_deref(),
                Some("fixture-served"),
                "schema {version}"
            );
            assert_eq!(
                storage.embedding_candidates(&stage, 16).unwrap().len(),
                1,
                "schema {version}"
            );
        }
        if version >= 6 {
            assert_eq!(
                storage.llm_usage_for_job(1).unwrap()[0].prompt_tokens,
                Some(3),
                "schema {version}"
            );
        }
        if version >= 7 {
            let page = storage
                .list_proposals(&ProposalQuery {
                    target: ProposalTarget::Vmem,
                    scope: "vault".into(),
                    status: ProposalStatus::Pending,
                    after_id: 0,
                    limit: 1,
                })
                .unwrap();
            assert_eq!(
                page.items[0].draft.payload["text"], "historical proposal",
                "schema {version}"
            );
        }
        let db = storage.lock().unwrap();
        assert_eq!(
            db.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
                .unwrap(),
            "ok",
            "schema {version}"
        );
        assert!(
            !db.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='vmem_tombstones')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .unwrap(),
            "schema {version}"
        );
        if version >= 8 {
            let recipe: String = db
                .query_row(
                    "SELECT recipe FROM vmem_enrichment_jobs WHERE job_id=1",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(recipe, "recipe", "schema {version}");
        }
        if version >= 9 {
            let barrier: i64 = db
                .query_row(
                    "SELECT barrier FROM amem_reconciliations WHERE machine_id='fixture'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(barrier, 1, "schema {version}");
        }
    }
}

#[test]
fn backup_reads_committed_wal_without_migrating_or_checkpointing() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("server.db");
    let mut writer = asrv_index::open(&path).unwrap();
    writer.pragma_update(None, "wal_autocheckpoint", 0).unwrap();
    asrv_index::migrate(&mut writer, &MIGRATIONS[..1]).unwrap();
    writer
        .execute("INSERT INTO machines VALUES ('fixture',7)", [])
        .unwrap();
    let wal = data.path().join("server.db-wal");
    let original = fs::read(&path).unwrap();
    let pending = fs::read(&wal).unwrap();
    assert!(!pending.is_empty());

    let backup = data.path().join("backup.db");
    SqliteStorageBackend::backup_read_only(data.path(), &backup).unwrap();
    let copy =
        Connection::open_with_flags(&backup, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    assert_eq!(asrv_index::schema_version(&copy).unwrap(), 1);
    let machine: String = copy
        .query_row("SELECT machine_id FROM machines", [], |row| row.get(0))
        .unwrap();
    assert_eq!(machine, "fixture");
    let integrity: String = copy
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    assert_eq!(asrv_index::schema_version(&writer).unwrap(), 1);
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(fs::read(&wal).unwrap(), pending);
}

#[test]
fn newer_database_is_refused_before_any_persistent_changes() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("server.db");
    let db = Connection::open(&path).unwrap();
    let supported = MIGRATIONS.len() as u32;
    db.pragma_update(None, "user_version", supported + 1)
        .unwrap();
    drop(db);
    let original = fs::read(&path).unwrap();
    let destination = data.path().join("backup.db");
    let expected = crate::SchemaTooNew {
        found: supported + 1,
        supported,
    };
    let backup = SqliteStorageBackend::backup_read_only(data.path(), &destination).unwrap_err();
    assert_eq!(backup.downcast_ref(), Some(&expected));
    let open = SqliteStorageBackend::open(data.path()).err().unwrap();
    assert_eq!(open.downcast_ref(), Some(&expected));
    assert!(!destination.exists());
    assert_eq!(fs::read(path).unwrap(), original);
}

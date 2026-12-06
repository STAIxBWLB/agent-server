use asrv_index::{
    EmbeddingNamespace, HYBRID_SCHEMA, HybridIndex, IndexError, IndexItem, ItemKey, ItemScope,
    ItemVector, PrivacyTier, PutReport, SearchFilter, fuse_rrf, migrate,
};
use rusqlite::Connection;

const FIRST_SHA: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const NEXT_SHA: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

fn item<'a>(key: &'a ItemKey, sha: &'a str, body: &'a str) -> IndexItem<'a> {
    IndexItem {
        key,
        machine_id: "machine",
        session_id: Some("session"),
        content_sha256: sha,
        body,
        privacy_tier: PrivacyTier::Private,
    }
}

#[test]
fn scoped_search_keeps_namespaces_and_revisions_separate() {
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA]).unwrap();

    let entry = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "shared".into(),
    };
    let note = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "vault".into(),
        item_id: "shared".into(),
    };
    let primary = EmbeddingNamespace {
        model: "example",
        version: "1",
        dimensions: 2,
    };
    let secondary = EmbeddingNamespace {
        version: "2",
        ..primary
    };
    let wide = EmbeddingNamespace {
        dimensions: 3,
        ..primary
    };
    let project = SearchFilter {
        project_id: Some("project"),
        ..Default::default()
    };

    let mut index = HybridIndex::new(&mut db);
    for _ in 0..2 {
        index
            .upsert_items(&[
                item(&entry, FIRST_SHA, "fresh primary body"),
                item(&note, FIRST_SHA, "fresh archived body"),
            ])
            .unwrap();
    }
    for (namespace, key, values) in [
        (&primary, &entry, &[1.0, 0.0][..]),
        (&primary, &note, &[0.6, 0.8][..]),
        (&secondary, &note, &[0.0, 1.0][..]),
        (&wide, &note, &[0.0, 1.0, 0.0][..]),
    ] {
        index
            .put_vectors(
                namespace,
                &[ItemVector {
                    key,
                    expected_sha256: FIRST_SHA,
                    values,
                }],
            )
            .unwrap();
    }
    let lexical = index.search_lexical("fresh", project, 10).unwrap();
    let vector = index
        .search_vector(&primary, &[1.0, 0.0], project, 10)
        .unwrap();
    assert_eq!(lexical.len(), 1);
    assert_eq!(vector.len(), 1);
    assert_eq!(lexical[0].key, entry);
    assert_eq!(vector[0].key, entry);
    let fused = fuse_rrf(&lexical, &vector);
    assert_eq!(fused[0].key, entry);
    assert_eq!(fused[0].score, 2.0 / 61.0);

    let hits = index
        .search_vector(&secondary, &[0.0, 1.0], SearchFilter::default(), 10)
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, note);
    assert_eq!(hits[0].score, 1.0);
    assert!(
        index
            .search_vector(&wide, &[0.0, 1.0], SearchFilter::default(), 10)
            .is_err()
    );
    let hits = index
        .search_vector(&wide, &[0.0, 1.0, 0.0], SearchFilter::default(), 10)
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, note);

    index
        .upsert_items(&[item(&note, NEXT_SHA, "revised note")])
        .unwrap();
    let report = index
        .put_vectors(
            &secondary,
            &[
                ItemVector {
                    key: &note,
                    expected_sha256: FIRST_SHA,
                    values: &[0.0, 1.0],
                },
                ItemVector {
                    key: &entry,
                    expected_sha256: FIRST_SHA,
                    values: &[1.0, 0.0],
                },
            ],
        )
        .unwrap();
    assert_eq!(
        report,
        PutReport {
            written: 1,
            stale: vec![note.clone()]
        }
    );
    let hits = index
        .search_vector(&secondary, &[1.0, 0.0], SearchFilter::default(), 10)
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].key, entry);
    assert!(
        index
            .search_lexical("archived", SearchFilter::default(), 10)
            .unwrap()
            .is_empty()
    );
    let revised = index
        .search_lexical("revised", SearchFilter::default(), 10)
        .unwrap();
    assert_eq!(revised[0].content_sha256, NEXT_SHA);
    assert_eq!(revised[0].key, note);
}

#[test]
fn namespace_id_and_blob_encoding_are_portable() {
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA]).unwrap();
    let namespace = EmbeddingNamespace {
        model: "example",
        version: "1",
        dimensions: 2,
    };
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "entry".into(),
    };
    assert_eq!(
        namespace.id(),
        "841a6ae221dd7815737d4b703fdb50624461c3ee060159d17781bc9bb9769768"
    );
    let mut index = HybridIndex::new(&mut db);
    index
        .upsert_items(&[item(&key, FIRST_SHA, "body")])
        .unwrap();
    index
        .put_vectors(
            &namespace,
            &[ItemVector {
                key: &key,
                expected_sha256: FIRST_SHA,
                values: &[0.0, -1.0],
            }],
        )
        .unwrap();
    let bytes: Vec<u8> = db
        .query_row("SELECT vector FROM item_vectors", [], |row| row.get(0))
        .unwrap();
    assert_eq!(bytes, [0, 0, 0, 0, 0, 0, 128, 191]);
}

#[test]
fn conflicting_entry_id_and_invalid_input_are_distinct() {
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA]).unwrap();
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "entry".into(),
    };
    let mut index = HybridIndex::new(&mut db);
    index
        .upsert_items(&[item(&key, FIRST_SHA, "original text")])
        .unwrap();
    assert!(matches!(
        index.upsert_items(&[item(&key, NEXT_SHA, "changed text")]),
        Err(IndexError::Conflict(conflicting_key)) if conflicting_key == key
    ));
    assert!(matches!(
        index.upsert_items(&[item(&key, "bad digest", "invalid text")]),
        Err(IndexError::Invalid(_))
    ));
    let hits = index
        .search_lexical("original", SearchFilter::default(), 1)
        .unwrap();
    assert_eq!(hits[0].content_sha256, FIRST_SHA);
    let tier: String = db
        .query_row("SELECT privacy_tier FROM amem_entries", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(tier, "private");
}

#[test]
fn vector_operations_require_pinned_model_and_version() {
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA]).unwrap();
    let mut index = HybridIndex::new(&mut db);
    let key = ItemKey {
        scope: ItemScope::Amem,
        scope_id: "project".into(),
        item_id: "entry".into(),
    };
    index
        .upsert_items(&[item(&key, FIRST_SHA, "body")])
        .unwrap();
    let values = &[1.0, 0.0];
    let vectors = [ItemVector {
        key: &key,
        expected_sha256: FIRST_SHA,
        values,
    }];
    let pinned = EmbeddingNamespace {
        model: "latest-gen-2",
        version: "release-latest-2",
        dimensions: 2,
    };
    for alias in [
        "latest",
        "LaTeSt",
        "foo-latest",
        "foo-LATEST",
        "foo:latest",
        "foo:LaTeSt",
        "foo@latest",
        "foo@LaTeSt",
        "foo/latest",
        "foo/LaTeSt",
    ] {
        for namespace in [
            EmbeddingNamespace {
                model: alias,
                ..pinned
            },
            EmbeddingNamespace {
                version: alias,
                ..pinned
            },
        ] {
            let is_alias_error = |error| {
                matches!(
                    error,
                    IndexError::Invalid(
                        "embedding model and version must be pinned, not a moving alias"
                    )
                )
            };
            assert!(is_alias_error(
                index.put_vectors(&namespace, &vectors).unwrap_err()
            ));
            assert!(is_alias_error(
                index
                    .search_vector(&namespace, values, SearchFilter::default(), 1)
                    .unwrap_err()
            ));
        }
    }
    for model in [pinned.model, "nomic-embed-text:v1.5", "embedding-2"] {
        let namespace = EmbeddingNamespace { model, ..pinned };
        assert_eq!(index.put_vectors(&namespace, &vectors).unwrap().written, 1);
        assert_eq!(
            index
                .search_vector(&namespace, values, SearchFilter::default(), 1)
                .unwrap()[0]
                .key,
            key
        );
    }
}

#[test]
fn search_filters_distinguish_projects_vaults_and_source_kinds() {
    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA]).unwrap();
    let mut index = HybridIndex::new(&mut db);
    let keys = [
        (ItemScope::Amem, "project-a", "entry-a"),
        (ItemScope::Amem, "project-b", "entry-b"),
        (ItemScope::Vmem, "vault-a", "note"),
        (ItemScope::Vmem, "vault-b", "note"),
    ]
    .map(|(scope, scope_id, item_id)| ItemKey {
        scope,
        scope_id: scope_id.into(),
        item_id: item_id.into(),
    });
    let namespace = EmbeddingNamespace {
        model: "example",
        version: "1",
        dimensions: 2,
    };
    for key in &keys {
        index
            .upsert_items(&[item(key, FIRST_SHA, "matching body")])
            .unwrap();
        index
            .put_vectors(
                &namespace,
                &[ItemVector {
                    key,
                    expected_sha256: FIRST_SHA,
                    values: &[1.0, 0.0],
                }],
            )
            .unwrap();
    }
    for (filter, expected) in [
        (SearchFilter::default(), &keys[..]),
        (
            SearchFilter {
                project_id: Some("project-a"),
                ..Default::default()
            },
            &keys[..1],
        ),
        (
            SearchFilter {
                vault_id: Some("vault-a"),
                ..Default::default()
            },
            &keys[2..3],
        ),
        (
            SearchFilter {
                scope: Some(ItemScope::Amem),
                ..Default::default()
            },
            &keys[..2],
        ),
        (
            SearchFilter {
                scope: Some(ItemScope::Vmem),
                ..Default::default()
            },
            &keys[2..],
        ),
    ] {
        for hits in [
            index.search_lexical("matching", filter, 10).unwrap(),
            index
                .search_vector(&namespace, &[1.0, 0.0], filter, 10)
                .unwrap(),
        ] {
            let actual: Vec<_> = hits.into_iter().map(|hit| hit.key).collect();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn cjk_migration_backfills_particles_and_preserves_latin_ranking() {
    use asrv_index::CJK_LEXICAL_SCHEMA;

    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA]).unwrap();
    let key = |scope, id: &str| ItemKey {
        scope,
        scope_id: "fixture".into(),
        item_id: id.into(),
    };
    let particle = key(ItemScope::Vmem, "particle");
    let separated = key(ItemScope::Amem, "separated");
    let exact = key(ItemScope::Amem, "exact");
    let unrelated = key(ItemScope::Vmem, "unrelated");
    HybridIndex::new(&mut db)
        .upsert_items(&[
            item(&particle, FIRST_SHA, "사업단은 서버를 운영합니다. archive"),
            item(
                &separated,
                FIRST_SHA,
                "다른 사업 장소에서 업단 발표. archive archive",
            ),
            item(&exact, FIRST_SHA, "사업단 정리"),
            item(&unrelated, FIRST_SHA, "archive server fixture"),
        ])
        .unwrap();
    let latin = |db: &mut Connection| {
        HybridIndex::new(db)
            .search_lexical("archive", SearchFilter::default(), 10)
            .unwrap()
            .into_iter()
            .map(|hit| (hit.key, hit.score.to_bits()))
            .collect::<Vec<_>>()
    };
    let before = latin(&mut db);
    assert_eq!(before.len(), 3);
    migrate(&mut db, &[HYBRID_SCHEMA, CJK_LEXICAL_SCHEMA]).unwrap();
    assert_eq!(latin(&mut db), before);
    let index = HybridIndex::new(&mut db);
    let search = |query| {
        index
            .search_lexical(query, SearchFilter::default(), 10)
            .unwrap()
            .into_iter()
            .map(|hit| hit.key)
            .collect::<Vec<_>>()
    };
    assert_eq!(search("사업단"), [exact, particle.clone()]);
    assert_eq!(search("서버"), std::slice::from_ref(&particle));
    assert_eq!(search("서버 archive"), std::slice::from_ref(&particle));
    assert_eq!(search("사업단! archive"), [particle]);
}

#[test]
fn cjk_index_stays_current_and_respects_scopes_and_run_boundaries() {
    use asrv_index::CJK_LEXICAL_SCHEMA;

    let mut db = Connection::open_in_memory().unwrap();
    migrate(&mut db, &[HYBRID_SCHEMA, CJK_LEXICAL_SCHEMA]).unwrap();
    let key = |scope, id: &str| ItemKey {
        scope,
        scope_id: "fixture".into(),
        item_id: id.into(),
    };
    let updated = key(ItemScope::Vmem, "note");
    let amem = key(ItemScope::Amem, "entry");
    let decoy = key(ItemScope::Vmem, "decoy");
    let mut index = HybridIndex::new(&mut db);
    index
        .upsert_items(&[
            item(&updated, FIRST_SHA, "서버를 운영합니다."),
            item(&amem, FIRST_SHA, "서버를 검토합니다."),
            item(&decoy, FIRST_SHA, "서울과 울산을 비교합니다."),
        ])
        .unwrap();
    let filter = SearchFilter {
        scope: Some(ItemScope::Vmem),
        ..Default::default()
    };
    assert_eq!(
        index.search_lexical("서버", filter, 10).unwrap()[0].key,
        updated
    );
    // The two grams are present, but belong to separate runs.
    assert!(
        index
            .search_lexical("서울울", filter, 10)
            .unwrap()
            .is_empty()
    );
    assert!(
        index
            .search_lexical("서울산", filter, 10)
            .unwrap()
            .is_empty()
    );
    index
        .upsert_items(&[item(&updated, NEXT_SHA, "서버를 교체했습니다. 東京駅前")])
        .unwrap();
    let japanese = index.search_lexical("東京駅", filter, 10).unwrap();
    assert_eq!(japanese[0].key, updated);
    assert_eq!(japanese[0].content_sha256, NEXT_SHA);
    // NFD query is normalized using the same NFC rule as the index.
    assert_eq!(
        index.search_lexical("서버", filter, 10).unwrap()[0].key,
        updated
    );
    index
        .upsert_items(&[item(&updated, FIRST_SHA, "교체 완료")])
        .unwrap();
    assert!(index.search_lexical("서버", filter, 10).unwrap().is_empty());

    db.execute("DELETE FROM amem_entries WHERE entry_id='entry'", [])
        .unwrap();
    assert!(
        HybridIndex::new(&mut db)
            .search_lexical("서버", SearchFilter::default(), 10)
            .unwrap()
            .is_empty()
    );
}

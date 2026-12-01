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

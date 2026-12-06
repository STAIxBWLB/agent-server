use super::*;

pub(super) fn dimensions(ns: &EmbeddingNamespace<'_>) -> Result<i32> {
    ns.validate()?;
    if ns.dimensions > 16000 {
        return Err(StorageError::PostgresDimensions.into());
    }
    Ok(i32::try_from(ns.dimensions)?)
}

fn validate_vector(ns: &EmbeddingNamespace<'_>, vector: &[f32]) -> Result<()> {
    if vector.len() != ns.dimensions {
        return Err(invalid("vector dimensions do not match the namespace"));
    }
    let norm: f64 = vector.iter().map(|&value| f64::from(value).powi(2)).sum();
    if !(0.999..=1.001).contains(&norm) {
        return Err(invalid("vector must be finite and normalized"));
    }
    Ok(())
}

pub(super) fn put(
    tx: &mut Transaction<'_>,
    ns: &EmbeddingNamespace<'_>,
    vectors: &[ItemVector<'_>],
) -> Result<PutReport> {
    let dims = dimensions(ns)?;
    let mut report = PutReport::default();
    if vectors.is_empty() {
        return Ok(report);
    }
    let namespace = ns.id();
    tx.execute(
        "INSERT INTO namespaces VALUES ($1,$2,$3,$4) ON CONFLICT(id) DO NOTHING",
        &[&namespace, &ns.model, &ns.version, &dims],
    )?;
    for vector in vectors {
        validate_vector(ns, vector.values)?;
        if vector.expected_sha256.len() != 64
            || !vector
                .expected_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        {
            return Err(invalid("content SHA-256 must be 64 hexadecimal digits"));
        }
        let key = vector.key;
        let count = tx.execute(
            "INSERT INTO vectors(namespace_id,dimensions,item_id,content_sha256,embedding)
             SELECT $1,$2,id,content_sha256,$3::real[]::vector FROM items
             WHERE kind=$4 AND scope_id=$5 AND item_id=$6 AND content_sha256=$7
             ON CONFLICT(namespace_id,item_id) DO UPDATE SET
                content_sha256=excluded.content_sha256,embedding=excluded.embedding",
            &[
                &namespace,
                &dims,
                &vector.values,
                &kind(key.scope),
                &key.scope_id,
                &key.item_id,
                &vector.expected_sha256,
            ],
        )?;
        if count == 0 {
            report.stale.push(key.clone());
        } else {
            report.written += 1;
        }
    }
    Ok(report)
}

fn hits(rows: Vec<::postgres::Row>) -> Result<Vec<SearchHit>> {
    rows.into_iter()
        .map(|r| {
            Ok(SearchHit {
                key: ItemKey {
                    scope: scope(r.get(0))?,
                    scope_id: r.get(1),
                    item_id: r.get(2),
                },
                content_sha256: r.get(3),
                score: r.get(4),
            })
        })
        .collect()
}

pub(super) fn lexical(
    db: &mut Client,
    query: &str,
    filter: SearchFilter<'_>,
    limit: usize,
) -> Result<Vec<SearchHit>> {
    if !query.is_ascii() && limit != 0 {
        let terms = asrv_index::cjk::split_terms(query);
        if !terms.runs.is_empty() {
            return lexical_cjk(db, &terms, filter, limit);
        }
    }
    let words: Vec<_> = query.split_whitespace().collect();
    if words.is_empty() || limit == 0 {
        return Ok(Vec::new());
    }
    hits(db.query(
        "WITH terms AS (
            SELECT phraseto_tsquery('simple',word) AS q FROM unnest($1::text[]) AS word
         ), joined AS (
            SELECT string_agg('(' || q::text || ')', ' & ')::tsquery AS q
            FROM terms WHERE numnode(q)>0
         )
         SELECT i.kind,i.scope_id,i.item_id,i.content_sha256,ts_rank(i.document,j.q)::float8 AS score
         FROM items i CROSS JOIN joined j WHERE i.document @@ j.q
           AND ($2::text IS NULL OR i.kind=$2)
           AND (($3::text IS NULL AND $4::text IS NULL) OR
                (i.kind='amem' AND i.scope_id=$3) OR (i.kind='vmem' AND i.scope_id=$4))
         ORDER BY score DESC,i.kind COLLATE \"C\",i.scope_id COLLATE \"C\",i.item_id COLLATE \"C\" LIMIT $5",
        &[&words,&filter.scope.map(kind),&filter.project_id,&filter.vault_id,&i64::try_from(limit).unwrap_or(i64::MAX)],
    )?)
}

fn lexical_cjk(
    db: &mut Client,
    terms: &asrv_index::cjk::SearchTerms,
    filter: SearchFilter<'_>,
    limit: usize,
) -> Result<Vec<SearchHit>> {
    let grams = cjk::distinct_grams(terms.runs.iter().map(String::as_str)).join(" & ");
    hits(db.query(
        "WITH latin_terms AS (
            SELECT phraseto_tsquery('simple',word) AS q FROM unnest($1::text[]) AS word
         ), query AS (
            SELECT string_agg('(' || q::text || ')', ' & ')::tsquery AS latin,
                   to_tsquery('simple',$6) AS grams
            FROM latin_terms WHERE numnode(q)>0
         )
         SELECT i.kind,i.scope_id,i.item_id,i.content_sha256,
                ts_rank(i.cjk_document,q.grams)::float8 AS score
         FROM items i CROSS JOIN query q
         WHERE i.cjk_document @@ q.grams
           AND (q.latin IS NULL OR i.document @@ q.latin)
           AND NOT EXISTS (
               SELECT FROM unnest($7::text[]) AS run WHERE strpos(i.cjk_text COLLATE \"C\",run)=0
           )
           AND ($2::text IS NULL OR i.kind=$2)
           AND (($3::text IS NULL AND $4::text IS NULL) OR
                (i.kind='amem' AND i.scope_id=$3) OR (i.kind='vmem' AND i.scope_id=$4))
         ORDER BY NOT EXISTS (
             SELECT FROM unnest($7::text[]) AS run
             WHERE strpos(i.cjk_exact COLLATE \"C\",' ' || run || ' ')=0
         ) DESC,score DESC,i.kind COLLATE \"C\",i.scope_id COLLATE \"C\",i.item_id COLLATE \"C\" LIMIT $5",
        &[&terms.tokens,&filter.scope.map(kind),&filter.project_id,&filter.vault_id,
          &i64::try_from(limit).unwrap_or(i64::MAX),&grams,&terms.runs],
    )?)
}

// pgvector accumulates in Float32. Near-ties may differ from SQLite.
pub(super) fn vector(
    db: &mut Client,
    ns: &EmbeddingNamespace<'_>,
    query: &[f32],
    filter: SearchFilter<'_>,
    limit: usize,
) -> Result<Vec<SearchHit>> {
    dimensions(ns)?;
    validate_vector(ns, query)?;
    hits(db.query(
        "SELECT i.kind,i.scope_id,i.item_id,i.content_sha256,-(v.embedding <#> $1::real[]::vector) AS score
         FROM vectors v JOIN items i ON i.id=v.item_id AND i.content_sha256=v.content_sha256
         WHERE v.namespace_id=$2 AND ($3::text IS NULL OR i.kind=$3)
           AND (($4::text IS NULL AND $5::text IS NULL) OR
                (i.kind='amem' AND i.scope_id=$4) OR (i.kind='vmem' AND i.scope_id=$5))
         ORDER BY score DESC,i.kind COLLATE \"C\",i.scope_id COLLATE \"C\",i.item_id COLLATE \"C\" LIMIT $6",
        &[&query,&ns.id(),&filter.scope.map(kind),&filter.project_id,&filter.vault_id,&i64::try_from(limit).unwrap_or(i64::MAX)],
    )?)
}

pub(super) fn details(db: &mut Client, key: &ItemKey, hash: &str) -> Result<Option<SearchDetails>> {
    db.query_opt("SELECT machine_id,body FROM items WHERE kind=$1 AND scope_id=$2 AND item_id=$3 AND content_sha256=$4",
        &[&kind(key.scope),&key.scope_id,&key.item_id,&hash])?
        .map(|r| {
            let body=String::from_utf8(r.get(1))?;
            Ok(SearchDetails {machine_id:r.get(0),snippet:body.chars().take(240).collect()})
        }).transpose()
}

pub(super) fn delta(
    db: &mut Client,
    vault: &str,
    namespace: &str,
    since: i64,
    limit: u32,
) -> Result<Vec<VectorDelta>> {
    db.query(
        "SELECT d.sequence,i.item_id,d.content_sha256,n.model,n.version,n.dimensions,
                v.embedding::real[],d.created_at,d.upstream_model
         FROM deltas d JOIN items i ON i.id=d.item_id AND i.content_sha256=d.content_sha256
         JOIN vectors v ON v.namespace_id=d.namespace_id AND v.item_id=d.item_id AND v.content_sha256=d.content_sha256
         JOIN namespaces n ON n.id=d.namespace_id
         WHERE d.namespace_id=$1 AND i.kind='vmem' AND i.scope_id=$2 AND d.sequence>$3
         ORDER BY d.sequence LIMIT $4",&[&namespace,&vault,&since,&i64::from(limit)],
    )?.into_iter().map(|r| Ok(VectorDelta {
        cursor:r.get(0),stem:r.get(1),expected_sha:r.get(2),model:r.get(3),version:r.get(4),
        dimensions:u32::try_from(r.get::<_,i32>(5))?,
        bytes:r.get::<_,Vec<f32>>(6).into_iter().flat_map(f32::to_le_bytes).collect(),
        created_at:r.get(7),upstream_model:r.get(8),
    })).collect()
}

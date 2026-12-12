use std::collections::BTreeSet;

use asrv_index::{EmbeddingNamespace, IndexError, PrivacyTier};
use rusqlite::Connection;
use rusqlite::{OptionalExtension, TransactionBehavior, params};

use crate::{
    ArevDescriptorVector, Result, SkillMiningAmem, SkillMiningArevResolution,
    SkillMiningArevReview, SkillMiningInputs,
};

pub(super) const SCHEMA: &str = "CREATE TABLE arev_descriptor_vectors (
    namespace_id TEXT NOT NULL REFERENCES embedding_namespaces(id) ON DELETE CASCADE,
    descriptor_sha256 TEXT NOT NULL CHECK(length(descriptor_sha256)=64 AND descriptor_sha256 NOT GLOB '*[^0-9a-f]*'),
    vector BLOB NOT NULL CHECK(length(vector)>0 AND length(vector)%4=0),
    PRIMARY KEY(namespace_id, descriptor_sha256)
) STRICT;";

pub(super) fn inputs(
    db: &Connection,
    projects: &[String],
    namespace: &EmbeddingNamespace<'_>,
) -> Result<SkillMiningInputs> {
    namespace.validate()?;
    let namespace_id = namespace.id();
    validate_namespace(db, &namespace_id, namespace.dimensions)?;
    let mut inputs = SkillMiningInputs::default();
    let projects: BTreeSet<_> = projects.iter().collect();
    for project in projects {
        let null_kinds: i64 = db.query_row(
            "SELECT count(*) FROM amem_entries WHERE project_id=?1 AND kind IS NULL",
            [project],
            |row| row.get(0),
        )?;
        inputs.null_kind_count += u64::try_from(null_kinds)?;

        let mut statement = db.prepare(
            "SELECT a.project_id,a.entry_id,a.content_sha256,a.authored_at,a.task,
                    a.privacy_tier,f.body,v.vector
             FROM amem_entries a
             JOIN fts_items f ON f.rowid=-a.id AND f.content_sha256=a.content_sha256
             LEFT JOIN item_vectors v ON v.namespace_id=?2 AND v.kind='amem'
                AND v.scope_id=a.project_id AND v.item_id=a.entry_id
                AND v.content_sha256=a.content_sha256
             WHERE a.project_id=?1 AND a.kind='fail'
             ORDER BY a.authored_at,a.entry_id",
        )?;
        let rows = statement.query_map(params![project, namespace_id], |row| {
            let tier: String = row.get(5)?;
            let vector: Option<Vec<u8>> = row.get(7)?;
            Ok((
                SkillMiningAmem {
                    project: row.get(0)?,
                    entry_id: row.get(1)?,
                    content_sha256: row.get(2)?,
                    authored_at: row.get(3)?,
                    task: row.get(4)?,
                    privacy_tier: match tier.as_str() {
                        "standard" => PrivacyTier::Standard,
                        "private" => PrivacyTier::Private,
                        "pii" => PrivacyTier::Pii,
                        _ => return Err(rusqlite::Error::InvalidQuery),
                    },
                    body: row.get(6)?,
                    vector: vector
                        .map(|bytes| decode_vector(&bytes, namespace.dimensions))
                        .transpose()
                        .map_err(|_| {
                            rusqlite::Error::FromSqlConversionFailure(
                                7,
                                rusqlite::types::Type::Blob,
                                "invalid skill descriptor vector".into(),
                            )
                        })?,
                },
                (),
            ))
        })?;
        for row in rows {
            inputs.amem_failures.push(row?.0);
        }

        let mut statement = db.prepare(
            "SELECT project_id,packet_id,pr,at,content_sha256,row FROM arev_reviews
             WHERE project_id=?1 ORDER BY at,packet_id,head_sha,record_id",
        )?;
        for row in statement.query_map([project], |row| {
            Ok(SkillMiningArevReview {
                project: row.get(0)?,
                packet_id: row.get(1)?,
                pr: row
                    .get::<_, Option<i64>>(2)?
                    .map(u64::try_from)
                    .transpose()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?,
                at: row.get(3)?,
                content_sha256: row.get(4)?,
                row: row.get(5)?,
            })
        })? {
            inputs.arev_reviews.push(row?);
        }

        let mut statement = db.prepare(
            "SELECT project_id,finding_id,head_sha,pr,at,disposition,content_sha256
             FROM arev_resolutions WHERE project_id=?1 ORDER BY at,finding_id,head_sha",
        )?;
        for row in statement.query_map([project], |row| {
            Ok(SkillMiningArevResolution {
                project: row.get(0)?,
                finding_id: row.get(1)?,
                head_sha: row.get(2)?,
                pr: row
                    .get::<_, Option<i64>>(3)?
                    .map(u64::try_from)
                    .transpose()
                    .map_err(|_| rusqlite::Error::InvalidQuery)?,
                at: row.get(4)?,
                disposition: row.get(5)?,
                content_sha256: row.get(6)?,
            })
        })? {
            inputs.arev_resolutions.push(row?);
        }
    }
    Ok(inputs)
}

pub(super) fn descriptor_vectors(
    db: &Connection,
    namespace: &EmbeddingNamespace<'_>,
    hashes: &[String],
) -> Result<Vec<ArevDescriptorVector>> {
    namespace.validate()?;
    let namespace_id = namespace.id();
    validate_namespace(db, &namespace_id, namespace.dimensions)?;
    let mut result = Vec::new();
    for hash in hashes {
        if !valid_sha(hash) {
            return Err(IndexError::Invalid("invalid descriptor hash").into());
        }
        let vector: Option<Vec<u8>> = db
            .query_row(
                "SELECT vector FROM arev_descriptor_vectors
                 WHERE namespace_id=?1 AND descriptor_sha256=?2",
                params![namespace_id, hash],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(vector) = vector {
            let vector = decode_vector(&vector, namespace.dimensions)?;
            validate_vector(namespace, &vector)?;
            result.push(ArevDescriptorVector {
                descriptor_sha256: hash.clone(),
                vector,
            });
        }
    }
    Ok(result)
}

pub(super) fn put_descriptor_vectors(
    db: &mut Connection,
    namespace: &EmbeddingNamespace<'_>,
    vectors: &[ArevDescriptorVector],
) -> Result<()> {
    namespace.validate()?;
    let namespace_id = namespace.id();
    validate_namespace(db, &namespace_id, namespace.dimensions)?;
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    for item in vectors {
        if !valid_sha(&item.descriptor_sha256) {
            return Err(IndexError::Invalid("invalid descriptor hash").into());
        }
        validate_vector(namespace, &item.vector)?;
        let bytes: Vec<u8> = item
            .vector
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect();
        tx.execute(
            "INSERT INTO arev_descriptor_vectors(namespace_id,descriptor_sha256,vector)
             VALUES (?1,?2,?3) ON CONFLICT(namespace_id,descriptor_sha256) DO NOTHING",
            params![namespace_id, item.descriptor_sha256, bytes],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn validate_namespace(db: &Connection, id: &str, dimensions: usize) -> Result<()> {
    let stored: Option<i64> = db
        .query_row(
            "SELECT dimensions FROM embedding_namespaces WHERE id=?1",
            [id],
            |row| row.get(0),
        )
        .optional()?;
    if stored != Some(i64::try_from(dimensions)?) {
        return Err(IndexError::Invalid("unknown descriptor vector namespace").into());
    }
    Ok(())
}

fn valid_sha(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_vector(namespace: &EmbeddingNamespace<'_>, vector: &[f32]) -> Result<()> {
    if vector.len() != namespace.dimensions {
        return Err(IndexError::Invalid("vector dimensions do not match the namespace").into());
    }
    let norm_squared: f64 = vector.iter().map(|value| f64::from(*value).powi(2)).sum();
    if !norm_squared.is_finite() || !(0.999..=1.001).contains(&norm_squared) {
        return Err(IndexError::Invalid("vector must be finite and normalized").into());
    }
    Ok(())
}

fn decode_vector(bytes: &[u8], dimensions: usize) -> Result<Vec<f32>> {
    let (chunks, remainder) = bytes.as_chunks::<4>();
    if !remainder.is_empty() {
        return Err(
            IndexError::Corrupt("skill descriptor vector has an invalid byte length").into(),
        );
    }
    let values = chunks
        .iter()
        .copied()
        .map(f32::from_le_bytes)
        .collect::<Vec<_>>();
    if values.len() != dimensions {
        return Err(
            IndexError::Corrupt("skill descriptor vector has an invalid dimension count").into(),
        );
    }
    if values.iter().any(|value| !value.is_finite()) {
        return Err(
            IndexError::Corrupt("skill descriptor vector contains a non-finite value").into(),
        );
    }
    Ok(values)
}

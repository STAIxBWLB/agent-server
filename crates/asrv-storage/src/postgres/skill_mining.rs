use std::collections::BTreeSet;

use ::postgres::GenericClient;

use asrv_index::{EmbeddingNamespace, IndexError, PrivacyTier};

use crate::{
    ArevDescriptorVector, Result, SkillMiningAmem, SkillMiningArevResolution,
    SkillMiningArevReview, SkillMiningInputs,
};

pub(super) fn inputs(
    db: &mut impl GenericClient,
    projects: &[String],
    namespace: &EmbeddingNamespace<'_>,
) -> Result<SkillMiningInputs> {
    namespace.validate()?;
    let namespace_id = namespace.id();
    validate_namespace(db, &namespace_id, namespace.dimensions)?;
    let mut inputs = SkillMiningInputs::default();
    let projects: BTreeSet<_> = projects.iter().collect();
    for project in projects {
        let null_kinds: i64 = db
            .query_one(
                "SELECT count(*) FROM items WHERE kind='amem' AND scope_id=$1 AND note_kind IS NULL",
                &[project],
            )?
            .get(0);
        inputs.null_kind_count += u64::try_from(null_kinds)?;

        for row in db.query(
            "SELECT i.scope_id,i.item_id,i.content_sha256,i.authored_at,i.note_task,
                    i.privacy_tier,i.body,v.embedding::real[]
             FROM items i LEFT JOIN vectors v ON v.namespace_id=$1 AND v.item_id=i.id
                AND v.content_sha256=i.content_sha256
             WHERE i.kind='amem' AND i.scope_id=$2 AND i.note_kind='fail'
             ORDER BY i.authored_at,i.item_id COLLATE \"C\"",
            &[&namespace_id, project],
        )? {
            let tier: String = row.get(5);
            let body: Vec<u8> = row.get(6);
            let vector: Option<Vec<f32>> = row.get(7);
            inputs.amem_failures.push(SkillMiningAmem {
                project: row.get(0),
                entry_id: row.get(1),
                content_sha256: row.get(2),
                authored_at: row.get(3),
                task: row.get(4),
                privacy_tier: match tier.as_str() {
                    "standard" => PrivacyTier::Standard,
                    "private" => PrivacyTier::Private,
                    "pii" => PrivacyTier::Pii,
                    _ => return Err(IndexError::Corrupt("unknown stored privacy tier").into()),
                },
                body: String::from_utf8(body)?,
                vector,
            });
        }

        for row in db.query(
            "SELECT project_id,packet_id,pr,at,content_sha256,row FROM arev_reviews
             WHERE project_id=$1 ORDER BY at COLLATE \"C\",packet_id COLLATE \"C\",
                head_sha COLLATE \"C\",record_id COLLATE \"C\"",
            &[project],
        )? {
            let pr: Option<i64> = row.get(2);
            inputs.arev_reviews.push(SkillMiningArevReview {
                project: row.get(0),
                packet_id: row.get(1),
                pr: pr.map(u64::try_from).transpose()?,
                at: row.get(3),
                content_sha256: row.get(4),
                row: row.get(5),
            });
        }

        for row in db.query(
            "SELECT project_id,finding_id,head_sha,pr,at,disposition,content_sha256
             FROM arev_resolutions WHERE project_id=$1
             ORDER BY at COLLATE \"C\",finding_id COLLATE \"C\",head_sha COLLATE \"C\"",
            &[project],
        )? {
            let pr: Option<i64> = row.get(3);
            inputs.arev_resolutions.push(SkillMiningArevResolution {
                project: row.get(0),
                finding_id: row.get(1),
                head_sha: row.get(2),
                pr: pr.map(u64::try_from).transpose()?,
                at: row.get(4),
                disposition: row.get(5),
                content_sha256: row.get(6),
            });
        }
    }
    Ok(inputs)
}

pub(super) fn descriptor_vectors(
    db: &mut impl GenericClient,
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
        if let Some(row) = db.query_opt(
            "SELECT vector::real[] FROM arev_descriptor_vectors
             WHERE namespace_id=$1 AND descriptor_sha256=$2",
            &[&namespace_id, hash],
        )? {
            let vector: Vec<f32> = row.get(0);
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
    db: &mut ::postgres::Transaction<'_>,
    namespace: &EmbeddingNamespace<'_>,
    vectors: &[ArevDescriptorVector],
) -> Result<()> {
    namespace.validate()?;
    let namespace_id = namespace.id();
    validate_namespace(db, &namespace_id, namespace.dimensions)?;
    for item in vectors {
        if !valid_sha(&item.descriptor_sha256) {
            return Err(IndexError::Invalid("invalid descriptor hash").into());
        }
        validate_vector(namespace, &item.vector)?;
        db.execute(
            "INSERT INTO arev_descriptor_vectors(namespace_id,descriptor_sha256,vector)
             VALUES ($1,$2,$3::real[]::vector) ON CONFLICT(namespace_id,descriptor_sha256) DO NOTHING",
            &[&namespace_id, &item.descriptor_sha256, &item.vector],
        )?;
    }
    Ok(())
}

fn validate_namespace(db: &mut impl GenericClient, id: &str, dimensions: usize) -> Result<()> {
    let stored: Option<i32> = db
        .query_opt("SELECT dimensions FROM namespaces WHERE id=$1", &[&id])?
        .map(|row| row.get(0));
    if stored != Some(i32::try_from(dimensions)?) {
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

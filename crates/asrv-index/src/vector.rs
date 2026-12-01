use crate::{IndexError, error::Result};
use serde_json::to_string;
use sha2::{Digest, Sha256};

#[derive(Clone, Debug)]
pub struct EmbeddingNamespace<'a> {
    pub model: &'a str,
    pub version: &'a str,
    pub dimensions: usize,
}

impl EmbeddingNamespace<'_> {
    pub fn id(&self) -> String {
        // RFC 8785 orders these ASCII property names lexicographically.
        let model = to_string(self.model).expect("serializing a string cannot fail");
        let version = to_string(self.version).expect("serializing a string cannot fail");
        let canonical = format!(
            r#"{{"dimensions":{},"model":{model},"normalized":true,"version":{version}}}"#,
            self.dimensions
        );
        hex::encode(Sha256::digest(canonical.as_bytes()))
    }

    pub fn validate(&self) -> Result<()> {
        for name in [self.model.trim(), self.version.trim()] {
            if name.is_empty() {
                return Err(IndexError::Invalid(
                    "embedding model and version are required",
                ));
            }
            let alias = name.to_ascii_lowercase();
            if alias == "latest"
                || ["-latest", ":latest", "@latest", "/latest"]
                    .iter()
                    .any(|suffix| alias.ends_with(suffix))
            {
                return Err(IndexError::Invalid(
                    "embedding model and version must be pinned, not a moving alias",
                ));
            }
        }
        if self.dimensions == 0 {
            return Err(IndexError::Invalid("embedding dimensions must be positive"));
        }
        Ok(())
    }

    pub(crate) fn validate_vector(&self, values: &[f32]) -> Result<()> {
        if values.is_empty() || values.len() != self.dimensions {
            return Err(IndexError::Invalid(
                "vector dimensions do not match the namespace",
            ));
        }
        // Accumulate in f64 to avoid overflow and loss from long vectors.
        let norm_squared: f64 = values.iter().map(|&x| f64::from(x).powi(2)).sum();
        if !(0.999..=1.001).contains(&norm_squared) {
            return Err(IndexError::Invalid("vector must be finite and normalized"));
        }
        Ok(())
    }
}

pub(crate) fn encode(vector: &[f32]) -> Vec<u8> {
    vector
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect()
}

pub(crate) fn dot(blob: &[u8], query: &[f32]) -> Result<f64> {
    if blob.len() != std::mem::size_of_val(query) {
        return Err(IndexError::Corrupt(
            "vector blob length does not match its namespace",
        ));
    }
    let score: f64 = blob
        .as_chunks::<4>()
        .0
        .iter()
        .zip(query)
        .map(|(bytes, &q)| f64::from(f32::from_le_bytes(*bytes)) * f64::from(q))
        .sum();
    if !score.is_finite() {
        return Err(IndexError::Corrupt(
            "vector blob contains non-finite values",
        ));
    }
    Ok(score)
}

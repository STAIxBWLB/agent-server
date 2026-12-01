use crate::{EmbeddingNamespace, ItemKey, PrivacyTier};

pub const EMBED_BATCH: &str = "embed_batch";

#[derive(Debug)]
pub struct EmbeddingStage {
    pub namespace_id: String,
    pub provider: String,
    pub on_prem: bool,
    pub upstream_model: Option<String>,
}

pub struct EmbeddingCandidate {
    pub key: ItemKey,
    pub content_sha256: String,
    pub privacy_tier: PrivacyTier,
    pub body: String,
}

pub enum EmbeddingOutcome<'a> {
    Written {
        values: &'a [f32],
        upstream_model: &'a str,
    },
    SkippedOffPrem,
}

pub struct EmbeddingResult<'a> {
    pub item: &'a EmbeddingCandidate,
    pub outcome: EmbeddingOutcome<'a>,
}

impl EmbeddingStage {
    pub fn new(provider: String, namespace: &EmbeddingNamespace<'_>, on_prem: bool) -> Self {
        Self {
            namespace_id: namespace.id(),
            provider,
            on_prem,
            upstream_model: None,
        }
    }
}

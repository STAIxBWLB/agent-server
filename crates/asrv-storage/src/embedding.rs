use crate::{EmbeddingNamespace, ItemKey, PrivacyTier};

pub const EMBED_BATCH: &str = "embed_batch";

#[derive(Debug)]
pub struct EmbeddingStage {
    pub namespace_id: String,
    pub provider: String,
    pub on_prem: bool,
    pub upstream_model: Option<String>,
    pub failed_items: u64,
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
    Failed(EmbeddingItemFailure),
}

#[derive(Clone, Copy)]
pub enum EmbeddingItemFailure {
    EmptyInput,
    InputRejected,
    InvalidVector,
}

#[derive(Debug, PartialEq, Eq)]
pub enum EmbeddingStageError {
    ActiveNamespace,
    ProviderConflict,
    UpstreamModelChanged,
}

impl std::fmt::Display for EmbeddingStageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::ActiveNamespace => {
                "embedding rebuild requires a namespace other than the active namespace"
            }
            Self::ProviderConflict => {
                "embedding namespace already belongs to another provider configuration"
            }
            Self::UpstreamModelChanged => "upstream embedding model changed inside the namespace",
        })
    }
}

impl std::error::Error for EmbeddingStageError {}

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
            failed_items: 0,
        }
    }
}

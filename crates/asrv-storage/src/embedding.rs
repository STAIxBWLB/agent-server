use crate::{EmbeddingNamespace, ItemKey, PrivacyTier};

pub const EMBED_BATCH: &str = "embed_batch";

#[derive(Debug)]
pub struct EmbeddingStage {
    pub namespace_id: String,
    /// Known at staging time, and unavailable in older SQLite stage records
    /// until the first vector namespace has been persisted.
    pub dimensions: Option<usize>,
    pub provider: String,
    pub on_prem: bool,
    pub upstream_model: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EmbeddingProgress {
    pub written: u64,
    pub failed: u64,
    pub skipped: u64,
    pub upstream_model: Option<String>,
}

impl std::fmt::Display for EmbeddingProgress {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "written {}, failed {}, skipped {}, upstream model {}",
            self.written,
            self.failed,
            self.skipped,
            self.upstream_model.as_deref().unwrap_or("unavailable")
        )
    }
}

#[derive(Debug)]
pub struct EmbeddingSwitchError {
    pub reason: String,
    pub next: &'static str,
    pub progress: EmbeddingProgress,
}

impl std::fmt::Display for EmbeddingSwitchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{} ({})", self.reason, self.progress)
    }
}

impl std::error::Error for EmbeddingSwitchError {}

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
    Failed {
        reason: EmbeddingItemFailure,
        upstream_model: Option<&'a str>,
    },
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
                "embedding rebuild requires a namespace other than the active namespace; change model, version or dimensions"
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
            dimensions: Some(namespace.dimensions),
            provider,
            on_prem,
            upstream_model: None,
        }
    }
}

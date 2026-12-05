//! Content-free LLM usage records.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LlmTaskClass {
    DistillSession,
    AmemHygiene,
    VmemEnrich,
}

impl LlmTaskClass {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DistillSession => "distill_session",
            Self::AmemHygiene => "amem_hygiene",
            Self::VmemEnrich => "vmem_enrich",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LlmUsageStatus {
    Generated,
    OffPrem,
    InvalidInput,
    ProviderError,
    ProviderModelMismatch,
    InvalidOutput,
}

impl LlmUsageStatus {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Generated => "generated",
            Self::OffPrem => "off_prem",
            Self::InvalidInput => "invalid_input",
            Self::ProviderError => "provider_error",
            Self::ProviderModelMismatch => "provider_model_mismatch",
            Self::InvalidOutput => "invalid_output",
        }
    }
}

pub struct LlmUsage<'a> {
    pub job_id: i64,
    pub task_class: LlmTaskClass,
    pub provider: &'a str,
    pub model: &'a str,
    pub prompt_tokens: Option<u32>,
    pub completion_tokens: Option<u32>,
    pub latency_ms: u32,
    pub status: LlmUsageStatus,
}

//! Operator views over the job queue, embedding namespaces and the LLM usage ledger.

use crate::{EmbeddingProgress, JobErrorClass};

/// Dead-letter reason for a job whose last failure was retryable but which ran out of attempts.
pub const RETRY_EXHAUSTED: &str = "retry_exhausted";

/// Attempts a manual retry adds to a dead-lettered job's budget.
pub const RETRY_ATTEMPTS: u32 = 3;

impl JobErrorClass {
    /// Parse a stored class name.
    pub fn from_storage(value: &str) -> Option<Self> {
        Some(match value {
            "unsupported_kind" => Self::UnsupportedKind,
            "lease_expired" => Self::LeaseExpired,
            "transient" => Self::Transient,
            "embedding_config" => Self::EmbeddingConfig,
            "embedding_client" => Self::EmbeddingClient,
            "embedding_response" => Self::EmbeddingResponse,
            "embedding_transient" => Self::EmbeddingTransient,
            "provider_model_mismatch" => Self::ProviderModelMismatch,
            "enrichment_input" => Self::EnrichmentInput,
            "enrichment_response" => Self::EnrichmentResponse,
            "enrichment_config" => Self::EnrichmentConfig,
            "enrichment_auth" => Self::EnrichmentAuth,
            _ => return None,
        })
    }

    /// Why a dead-lettered job stopped. A terminal class names itself, and a retryable last
    /// failure reads as `retry_exhausted`. `enrichment_response` was terminal through 0.4.1,
    /// so such a row that stopped with budget left (`exhausted` false) keeps its class name.
    pub fn dead_letter_reason(self, exhausted: bool) -> &'static str {
        if self.is_terminal()
            || self == Self::UnsupportedKind
            || (self == Self::EnrichmentResponse && !exhausted)
        {
            self.as_str()
        } else {
            RETRY_EXHAUSTED
        }
    }
}

impl crate::DeadLetter {
    pub fn reason(&self) -> &'static str {
        self.error.dead_letter_reason(self.exhausted)
    }
}

/// Start of the UTC calendar month containing `now`.
pub fn utc_month_start(now: i64) -> crate::Result<i64> {
    Ok(crate::llm::utc_month(now)?.0)
}

/// Outcome of `StorageBackend::retry_dead_letter_job`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobRetry {
    /// Queued again with `RETRY_ATTEMPTS` more attempts; the lease fence is kept.
    Requeued,
    /// No dead-lettered job has this ID.
    NotDeadLetter,
    /// An enrichment or hygiene job already spent the total attempt ceiling.
    CeilingReached,
}

/// Per-namespace embedding coverage for `asrv index status`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceCoverage {
    pub namespace_id: String,
    pub provider: String,
    pub on_prem: bool,
    pub active: bool,
    /// State of the namespace's rebuild job.
    pub job_state: String,
    pub progress: EmbeddingProgress,
    /// Current revisions the namespace has not yet covered.
    pub remaining: u64,
}

/// One row of the LLM usage summary, grouped by provider, model, task class and status.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsageSummary {
    pub provider: String,
    pub model: String,
    pub task_class: crate::LlmTaskClass,
    pub status: crate::LlmUsageStatus,
    pub calls: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrichment_response_reads_retry_exhausted_only_when_the_budget_is_spent() {
        let class = JobErrorClass::EnrichmentResponse;
        assert_eq!(class.dead_letter_reason(true), RETRY_EXHAUSTED);
        // A row dead-lettered as terminal by 0.4.1 or earlier stopped with budget left.
        assert_eq!(class.dead_letter_reason(false), "enrichment_response");
        assert_eq!(
            JobErrorClass::Transient.dead_letter_reason(false),
            RETRY_EXHAUSTED
        );
        assert_eq!(
            JobErrorClass::EnrichmentInput.dead_letter_reason(true),
            "enrichment_input"
        );
    }
}

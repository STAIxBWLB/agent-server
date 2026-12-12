//! Content-free LLM usage records.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LlmTaskClass {
    DistillSession,
    AmemHygiene,
    VmemEnrich,
    SkillMiner,
}

impl LlmTaskClass {
    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "distill_session" => Some(Self::DistillSession),
            "amem_hygiene" => Some(Self::AmemHygiene),
            "vmem_enrich" => Some(Self::VmemEnrich),
            "skill_miner" => Some(Self::SkillMiner),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::DistillSession => "distill_session",
            Self::AmemHygiene => "amem_hygiene",
            Self::VmemEnrich => "vmem_enrich",
            Self::SkillMiner => "skill_miner",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LlmUsageStatus {
    Generated,
    LowMargin,
    OffPrem,
    InvalidInput,
    ProviderError,
    ProviderModelMismatch,
    InvalidOutput,
}

impl LlmUsageStatus {
    pub(crate) fn from_db(value: &str) -> Option<Self> {
        match value {
            "generated" => Some(Self::Generated),
            "low_margin" => Some(Self::LowMargin),
            "off_prem" => Some(Self::OffPrem),
            "invalid_input" => Some(Self::InvalidInput),
            "provider_error" => Some(Self::ProviderError),
            "provider_model_mismatch" => Some(Self::ProviderModelMismatch),
            "invalid_output" => Some(Self::InvalidOutput),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Generated => "generated",
            Self::LowMargin => "low_margin",
            Self::OffPrem => "off_prem",
            Self::InvalidInput => "invalid_input",
            Self::ProviderError => "provider_error",
            Self::ProviderModelMismatch => "provider_model_mismatch",
            Self::InvalidOutput => "invalid_output",
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct LlmUsage {
    pub job_id: i64,
    pub task_class: LlmTaskClass,
    pub provider: String,
    pub model: String,
    pub prompt_tokens: Option<u32>,
    pub completion_tokens: Option<u32>,
    pub latency_ms: u32,
    /// Unix time when the attempt started. Legacy records have no timestamp.
    pub recorded_at: Option<i64>,
    pub status: LlmUsageStatus,
}

pub(crate) fn utc_month(now: i64) -> crate::Result<(i64, i64)> {
    use time::{Date, Month, OffsetDateTime};
    let today = OffsetDateTime::from_unix_timestamp(now)?;
    let start = Date::from_calendar_date(today.year(), today.month(), 1)?;
    let next_year = today.year() + i32::from(today.month() == Month::December);
    let end = Date::from_calendar_date(next_year, today.month().next(), 1)?;
    Ok((
        start.midnight().assume_utc().unix_timestamp(),
        end.midnight().assume_utc().unix_timestamp(),
    ))
}

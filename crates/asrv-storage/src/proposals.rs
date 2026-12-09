//! Model-derived proposals and their immutable source bindings.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

pub const MAX_PROPOSAL_PAGE: u32 = 50;
pub const MAX_PROPOSAL_PAYLOAD_BYTES: usize = 16 * 1024;
const MAX_SOURCE_REFS: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProposalTarget {
    Amem,
    Vmem,
}

impl ProposalTarget {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Amem => "amem",
            Self::Vmem => "vmem",
        }
    }

    pub fn valid_scope(self, value: &str) -> bool {
        match self {
            Self::Amem => {
                !value.trim().is_empty()
                    && value.encode_utf16().count() <= 400
                    && !value.chars().any(char::is_control)
            }
            Self::Vmem => {
                !value.is_empty()
                    && value.len() <= 128
                    && value != "."
                    && value != ".."
                    && value
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProposalKind {
    Decision,
    Finding,
    Contract,
    Fail,
    Consolidate,
    Supersedes,
    Contradicts,
    Summary,
    InferLink,
    Assertion,
}

impl ProposalKind {
    pub fn distilled_label(self) -> Option<&'static str> {
        match self {
            Self::Decision => Some("Decision"),
            Self::Finding => Some("Finding"),
            Self::Contract => Some("Contract"),
            Self::Fail => Some("Failure"),
            _ => None,
        }
    }

    pub fn is_distilled(self) -> bool {
        self.distilled_label().is_some()
    }

    fn target(self) -> ProposalTarget {
        match self {
            Self::Summary | Self::InferLink | Self::Assertion => ProposalTarget::Vmem,
            _ => ProposalTarget::Amem,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProposalStatus {
    #[default]
    Pending,
    Pulled,
    Applied,
    Rejected,
    Stale,
}

impl ProposalStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Pulled => "pulled",
            Self::Applied => "applied",
            Self::Rejected => "rejected",
            Self::Stale => "stale",
        }
    }

    pub(crate) fn from_db(value: &str) -> Result<Self, ProposalError> {
        match value {
            "pending" => Ok(Self::Pending),
            "pulled" => Ok(Self::Pulled),
            "applied" => Ok(Self::Applied),
            "rejected" => Ok(Self::Rejected),
            "stale" => Ok(Self::Stale),
            _ => Err(ProposalError::Invalid),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProposalOrigin {
    ModelDerived,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProposalProducer {
    pub provider: String,
    pub model: String,
    pub version: String,
    pub prompt_sha256: String,
    pub created_at: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProposalSourceRef {
    pub kind: ProposalTarget,
    pub id: String,
    pub sha256: String,
}

/// The assertion candidate shared by generation and reviewed export.
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VmemAssertion {
    pub subject: String,
    pub relation: String,
    pub value: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub valid_from: Option<String>,
    pub evidence_quote: String,
    pub expected_sha: String,
}

impl VmemAssertion {
    pub fn valid_subject(subject: &str) -> bool {
        subject.strip_prefix("s:").is_some_and(valid_assertion_id)
    }

    /// Check the v0.22.1 assertion vocabulary and limits without reading source bytes.
    pub fn validate(&self) -> bool {
        Self::valid_subject(&self.subject)
            && valid_assertion_id(&self.relation)
            && text(&self.value, 1024)
            && !self.evidence_quote.trim().is_empty()
            && self.evidence_quote.len() <= 2048
            && self.valid_from.as_deref().is_none_or(valid_assertion_date)
    }

    pub fn evidence_occurs_once(&self, body: &str) -> bool {
        let quote = self.evidence_quote.as_str();
        if quote.is_empty() {
            return false;
        }
        let Some(first) = body.find(quote) else {
            return false;
        };
        // Advance just one character so overlapping occurrences count too.
        let matched = &body[first..];
        let next = matched.chars().next().expect("nonempty match").len_utf8();
        !matched[next..].contains(quote)
    }
}

fn valid_assertion_id(value: &str) -> bool {
    let lower_or_digit = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let mut bytes = value.bytes();
    value.len() <= 64
        && bytes.next().is_some_and(lower_or_digit)
        && bytes.all(|byte| lower_or_digit(byte) || byte == b'-')
}

fn valid_assertion_date(value: &str) -> bool {
    let digits =
        |part: &str, length| part.len() == length && part.bytes().all(|byte| byte.is_ascii_digit());
    let mut parts = value.split('-');
    let Some(year) = parts
        .next()
        .filter(|year| digits(year, 4))
        .and_then(|year| year.parse::<i32>().ok())
        .filter(|year| *year > 0)
    else {
        return false;
    };
    let Some(month) = parts.next() else {
        return true;
    };
    let Some(month) = digits(month, 2)
        .then(|| month.parse::<u8>().ok())
        .flatten()
        .and_then(|month| time::Month::try_from(month).ok())
    else {
        return false;
    };
    let Some(day) = parts.next() else {
        return true;
    };
    parts.next().is_none()
        && digits(day, 2)
        && day
            .parse::<u8>()
            .ok()
            .is_some_and(|day| time::Date::from_calendar_date(year, month, day).is_ok())
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ProposalPrivacyTier {
    Public,
    Private,
    Pii,
}

impl From<asrv_index::PrivacyTier> for ProposalPrivacyTier {
    fn from(tier: asrv_index::PrivacyTier) -> Self {
        match tier {
            asrv_index::PrivacyTier::Standard => Self::Public,
            asrv_index::PrivacyTier::Private => Self::Private,
            asrv_index::PrivacyTier::Pii => Self::Pii,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NewProposal {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub privacy_tier: Option<ProposalPrivacyTier>,
    pub target: ProposalTarget,
    pub scope: String,
    pub kind: ProposalKind,
    pub producer: ProposalProducer,
    pub source_refs: Vec<ProposalSourceRef>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expected_sha: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry_id: Option<String>,
    pub payload: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uncertainty: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub competing_interpretations: Vec<String>,
}

impl NewProposal {
    pub(crate) fn fingerprint(&self) -> crate::Result<[u8; 32]> {
        use sha2::{Digest, Sha256};

        fn remove_bindings(value: &mut Value) {
            match value {
                Value::Object(fields) => {
                    fields.retain(|key, _| {
                        !matches!(key.as_str(), "expectedSha" | "sha256" | "contentSha256")
                    });
                    fields.values_mut().for_each(remove_bindings);
                }
                Value::Array(items) => items.iter_mut().for_each(remove_bindings),
                _ => {}
            }
        }

        if self.kind == ProposalKind::InferLink
            && let (Some(path), Some(target)) = (
                self.payload.get("path").and_then(Value::as_str),
                self.payload.get("target").and_then(Value::as_str),
            )
        {
            return Ok(Sha256::digest(serde_json::to_vec(&(self.kind, path, target))?).into());
        }

        let mut payload = self.payload.clone();
        remove_bindings(&mut payload);
        payload.sort_all_objects();
        Ok(Sha256::digest(serde_json::to_vec(&(self.kind, payload))?).into())
    }

    pub(crate) fn source_is_existence_only(&self, source: &ProposalSourceRef) -> bool {
        self.kind == ProposalKind::InferLink
            && self.payload.get("target").and_then(Value::as_str) == Some(source.id.as_str())
            && self.payload.get("path").and_then(Value::as_str)
                != Some(format!("notes/{}.md", source.id).as_str())
    }

    pub(crate) fn validate(&self) -> Result<(), ProposalError> {
        let producer = &self.producer;
        if !self.target.valid_scope(&self.scope)
            || self.kind.target() != self.target
            || (self.target != ProposalTarget::Amem && self.privacy_tier.is_some())
            || !pinned(&producer.provider, 128)
            || !pinned(&producer.model, 512)
            || !pinned(&producer.version, 128)
            || !hex(&producer.prompt_sha256, 64)
            || producer.created_at.len() > 40
            || OffsetDateTime::parse(&producer.created_at, &Rfc3339).is_err()
            || self.source_refs.is_empty()
            || self.source_refs.len() > MAX_SOURCE_REFS
            || self
                .payload
                .as_object()
                .is_none_or(serde_json::Map::is_empty)
            || serde_json::to_vec(&self.payload)
                .map_or(true, |bytes| bytes.len() > MAX_PROPOSAL_PAYLOAD_BYTES)
            || self
                .uncertainty
                .as_ref()
                .is_some_and(|value| !text(value, 2048))
            || self.competing_interpretations.len() > 5
            || self
                .competing_interpretations
                .iter()
                .any(|value| !text(value, 2048))
        {
            return Err(ProposalError::Invalid);
        }
        let mut ids = std::collections::HashSet::new();
        if self.source_refs.iter().any(|source| {
            source.kind != self.target
                || !ids.insert(&source.id)
                || !hex(&source.sha256, 64)
                || match source.kind {
                    ProposalTarget::Amem => {
                        !(hex(&source.id, 32) || (self.kind.is_distilled() && hex(&source.id, 64)))
                    }
                    ProposalTarget::Vmem => !crate::valid_vmem_stem(&source.id),
                }
        }) {
            return Err(ProposalError::Invalid);
        }
        let bound = match (self.target, &self.expected_sha, &self.entry_id) {
            (ProposalTarget::Vmem, Some(sha), None) => self
                .source_refs
                .iter()
                .any(|source| &source.sha256 == sha && !self.source_is_existence_only(source)),
            (ProposalTarget::Amem, None, Some(id)) => {
                self.source_refs.iter().any(|source| &source.id == id)
            }
            _ => false,
        };
        if !bound {
            return Err(ProposalError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Proposal {
    pub id: i64,
    pub status: ProposalStatus,
    pub origin: ProposalOrigin,
    #[serde(flatten)]
    pub draft: NewProposal,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_receipt_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProposalQuery {
    pub target: ProposalTarget,
    pub scope: String,
    #[serde(default)]
    pub status: ProposalStatus,
    #[serde(default)]
    pub after_id: i64,
    #[serde(default = "default_page_size")]
    pub limit: u32,
}

fn default_page_size() -> u32 {
    20
}

impl ProposalQuery {
    pub fn validate(&self) -> Result<(), ProposalError> {
        if !self.target.valid_scope(&self.scope)
            || self.after_id < 0
            || !(1..=MAX_PROPOSAL_PAGE).contains(&self.limit)
        {
            return Err(ProposalError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProposalPage {
    pub items: Vec<Proposal>,
    pub next_after_id: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProposalAck {
    pub status: ProposalStatus,
    pub local_receipt_id: Option<String>,
}

impl ProposalAck {
    pub(crate) fn validate(&self, id: i64) -> Result<(), ProposalError> {
        if id <= 0
            || self.status == ProposalStatus::Pending
            || self
                .local_receipt_id
                .as_ref()
                .is_some_and(|id| !token(id, 256))
        {
            return Err(ProposalError::Invalid);
        }
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum ProposalError {
    Invalid,
    NotFound,
    Conflict,
    Stale,
}

impl std::fmt::Display for ProposalError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Invalid => "invalid proposal input",
            Self::NotFound => "proposal not found",
            Self::Conflict => "proposal acknowledgement conflicts with existing state",
            Self::Stale => "proposal source is stale",
        })
    }
}

impl std::error::Error for ProposalError {}

fn text(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.chars().any(char::is_control)
}

fn token(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-:/@+".contains(&byte))
}

fn pinned(value: &str, max: usize) -> bool {
    let lower = value.to_ascii_lowercase();
    token(value, max)
        && lower != "latest"
        && !["-latest", ":latest", "@latest", "/latest"]
            .iter()
            .any(|suffix| lower.ends_with(suffix))
}

fn hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

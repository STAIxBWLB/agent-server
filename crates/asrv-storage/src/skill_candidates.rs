//! Durable, source-bound proposals for skill and rule drafts.

use crate::LineageScope;
use asrv_index::PrivacyTier;
use serde::{Deserialize, Serialize};

pub const SKILL_MINER: &str = "skill_miner";
pub const MAX_SKILL_CANDIDATE_PAGE: u32 = 100;
pub const MAX_SKILL_CANDIDATE_SOURCES: usize = 16;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillCandidateKind {
    Skill,
    Rule,
}

impl SkillCandidateKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Skill => "skill",
            Self::Rule => "rule",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillCandidateStatus {
    Pending,
    Accepted,
    Rejected,
}

impl SkillCandidateStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SkillCandidateSourceKind {
    Amem,
    Arev,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SkillCandidateSource {
    pub kind: SkillCandidateSourceKind,
    pub reference: String,
    pub finding_id: Option<String>,
    pub project: String,
    pub content_sha256: String,
    pub episode_id: String,
    pub task: Option<String>,
    pub pr: Option<u64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SkillCandidateProducer {
    pub provider: String,
    pub model: String,
    pub version: String,
    pub prompt_sha256: String,
    pub created_at: i64,
}

pub struct NewSkillCandidateJob {
    pub dedupe_key: String,
    pub group_scopes: Vec<LineageScope>,
    pub group_sha256: String,
    pub seed_ref: String,
    pub cluster_sha256: String,
    pub recipe: String,
}

pub struct SkillCandidateJob {
    pub group_scopes: Vec<LineageScope>,
    pub group_sha256: String,
    pub seed_ref: String,
    pub cluster_sha256: String,
    pub recipe: String,
    pub already_drafted: bool,
}

pub struct NewSkillCandidate {
    pub group_scopes: Vec<LineageScope>,
    pub group_sha256: String,
    pub seed_ref: String,
    pub recipe: String,
    pub kind: SkillCandidateKind,
    pub draft: String,
    pub sources: Vec<SkillCandidateSource>,
    pub privacy_tier: PrivacyTier,
    pub producer: SkillCandidateProducer,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillCandidate {
    pub id: String,
    pub origin: String,
    pub producer: SkillCandidateProducer,
    pub group_scopes: Vec<LineageScope>,
    pub kind: SkillCandidateKind,
    pub draft: String,
    pub sources: Vec<SkillCandidateSource>,
    pub privacy_tier: String,
    pub status: SkillCandidateStatus,
    pub stale: bool,
    pub created_at: i64,
    pub decided_at: Option<i64>,
}

pub(crate) fn privacy_tier_name(tier: PrivacyTier) -> &'static str {
    match tier {
        PrivacyTier::Standard => "standard",
        PrivacyTier::Private => "private",
        PrivacyTier::Pii => "pii",
    }
}

pub(crate) fn parse_privacy_tier(value: &str) -> Option<PrivacyTier> {
    match value {
        "standard" => Some(PrivacyTier::Standard),
        "private" => Some(PrivacyTier::Private),
        "pii" => Some(PrivacyTier::Pii),
        _ => None,
    }
}

pub(crate) fn candidate_id(group_sha256: &str, seed_ref: &str, recipe: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    for part in [group_sha256, seed_ref, recipe] {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    format!("{:x}", digest.finalize())
}

pub fn skill_candidate_group_sha256(scopes: &[LineageScope]) -> String {
    use sha2::{Digest, Sha256};
    let mut scopes = scopes.to_vec();
    scopes.sort();
    let bytes = serde_json::to_vec(&scopes).expect("lineage scopes serialize");
    format!("{:x}", Sha256::digest(bytes))
}

pub(crate) fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub(crate) fn supports_rule(sources: &[SkillCandidateSource]) -> bool {
    use std::collections::BTreeSet;

    let episodes = sources
        .iter()
        .map(|source| source.episode_id.as_str())
        .collect::<BTreeSet<_>>();
    let tasks = sources
        .iter()
        .filter_map(|source| {
            source
                .task
                .as_ref()
                .map(|task| (source.project.as_str(), task.as_str()))
        })
        .collect::<BTreeSet<_>>();
    let prs = sources
        .iter()
        .filter_map(|source| source.pr.map(|pr| (source.project.as_str(), pr)))
        .collect::<BTreeSet<_>>();
    episodes.len() >= 3 && (tasks.len() >= 2 || prs.len() >= 2)
}

pub fn skill_candidate_supports_rule(sources: &[SkillCandidateSource]) -> bool {
    supports_rule(sources)
}

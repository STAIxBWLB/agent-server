use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{NewProposal, ProposalPrivacyTier, Result};

pub const DISTILL_SESSION: &str = "distill_session";
pub const MAX_CAPTURE_ROWS: usize = 1000;
pub const MAX_CAPTURE_BYTES: usize = 4 * 1024 * 1024;

// agent-mem v0.53.0 host review import limits.
pub const MAX_DISTILL_SOURCE_REFS: usize = 16;
pub const MAX_DISTILL_REVIEW_TEXT_BYTES: usize = 4000;

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CaptureSession {
    pub machine_id: String,
    pub project: String,
    pub session: String,
    pub rows: Vec<CaptureRow>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CaptureRow {
    pub id: String,
    pub sha256: String,
    pub privacy_tier: ProposalPrivacyTier,
    pub text: String,
    pub paths: Vec<String>,
}

impl CaptureSession {
    pub(crate) fn key(&self) -> Result<String> {
        let refs: Vec<_> = self.rows.iter().map(|row| (&row.id, &row.sha256)).collect();
        let identity = serde_json::to_vec(&(&self.machine_id, &self.project, &self.session, refs))?;
        Ok(format!("{DISTILL_SESSION}:{:x}", Sha256::digest(identity)))
    }

    pub fn privacy_tier(&self) -> Option<ProposalPrivacyTier> {
        self.rows.iter().map(|row| row.privacy_tier).max()
    }

    pub(crate) fn binds(&self, proposals: &[NewProposal]) -> bool {
        proposals.len() <= 5
            && proposals.iter().all(|proposal| {
                proposal.kind.is_distilled()
                    && proposal.scope == self.project
                    && proposal.privacy_tier == self.privacy_tier()
                    && proposal.source_refs.iter().all(|source| {
                        self.rows
                            .iter()
                            .any(|row| row.id == source.id && row.sha256 == source.sha256)
                    })
            })
    }
}

//! Content-free shadow rows read from `adec shadow export --format jsonl`
//! (agent-decide.shadow-export/v1, agent-decide v0.3.1).
//!
//! One row per `(machine, shadowId)`: the decision or route proposal, plus the latest
//! outcome label recorded for it. `pii` stays exactly as exported, and `None` means unknown.

/// A `decision` or `route` proposal.
pub struct AdecProposal<'a> {
    pub shadow_id: &'a str,
    /// `decision` or `route`.
    pub kind: &'a str,
    pub at: &'a str,
    pub pii: Option<bool>,
    /// `questionId` for decisions, `policyId` for routes.
    pub subject_id: &'a str,
    /// `choice` for decisions, `alias` for routes.
    pub choice: Option<&'a str>,
    pub effort: Option<&'a str>,
    /// The exported JSON number, kept as text so no float is rounded.
    pub margin: &'a str,
    pub abstain: Option<bool>,
    pub fallback_applied: Option<bool>,
    pub content_sha256: &'a str,
    /// Server-computed prior parser hashes, for comparison only.
    pub legacy_sha256: &'a [String],
    /// The canonical, content-free export row as JSON.
    pub row: &'a str,
}

/// An `outcome` row labelling an earlier proposal.
pub struct AdecOutcome<'a> {
    pub shadow_id: &'a str,
    pub at: &'a str,
    pub label: &'a str,
    pub content_sha256: &'a str,
    /// Server-computed prior parser hashes, for comparison only.
    pub legacy_sha256: &'a [String],
}

pub struct AdecCursorAdvance<'a> {
    pub expected: Option<&'a str>,
    pub next: &'a str,
}

pub struct AdecIngest<'a> {
    pub machine_id: &'a str,
    pub project_id: &'a str,
    /// Cursor source, `adec:<project>`.
    pub source: &'a str,
    pub proposals: &'a [AdecProposal<'a>],
    pub outcomes: &'a [AdecOutcome<'a>],
    pub cursor: Option<AdecCursorAdvance<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdecConflict {
    /// The same shadow has a different proposal, project or same-time outcome.
    Row,
    /// The stored cursor is not the one this collector started from.
    Cursor,
}

impl std::fmt::Display for AdecConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Row => "an adec shadow with the same ID has different content",
            Self::Cursor => "the stored adec cursor moved since this export started",
        })
    }
}

impl std::error::Error for AdecConflict {}

pub(crate) fn validate(batch: &AdecIngest<'_>) -> crate::Result<()> {
    let text = |value: &str| {
        !value.trim().is_empty()
            && value.encode_utf16().count() <= 400
            && !value.chars().any(char::is_control)
    };
    let sha = |value: &str| {
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let ok = text(batch.machine_id)
        && text(batch.project_id)
        && batch.source == format!("adec:{}", batch.project_id)
        && batch.proposals.iter().all(|p| {
            text(p.shadow_id)
                && matches!(p.kind, "decision" | "route")
                && text(p.at)
                && text(p.subject_id)
                && p.choice.is_none_or(text)
                && p.effort.is_none_or(text)
                && text(p.margin)
                && sha(p.content_sha256)
        })
        && batch
            .outcomes
            .iter()
            .all(|o| text(o.shadow_id) && text(o.at) && text(o.label) && sha(o.content_sha256))
        && batch.cursor.as_ref().is_none_or(|c| {
            !c.next.is_empty()
                && c.next.len() <= 1024 * 1024
                && c.expected.is_none_or(|e| !e.is_empty())
        });
    if ok {
        Ok(())
    } else {
        Err(asrv_index::IndexError::Invalid("invalid adec ingest batch").into())
    }
}

pub(crate) fn flag(value: Option<bool>) -> Option<i64> {
    value.map(i64::from)
}

/// The stored, content-free view of one shadow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdecShadow {
    pub project_id: String,
    pub kind: Option<String>,
    pub pii: Option<bool>,
    pub subject_id: Option<String>,
    pub choice: Option<String>,
    pub effort: Option<String>,
    pub margin: Option<String>,
    pub abstain: Option<bool>,
    pub fallback_applied: Option<bool>,
    pub outcome_label: Option<String>,
}

pub(crate) struct StoredOutcome {
    pub project: String,
    pub at: Option<String>,
    pub sha: Option<String>,
    pub label: Option<String>,
    pub history: Option<String>,
}

const MAX_PRIOR_LABELS: usize = 128;

#[derive(serde::Serialize, serde::Deserialize)]
struct PriorLabel {
    until: i64,
    label: Option<String>,
}

/// Save the pre-transaction value once, even if a batch relabels the same
/// shadow several times. The discarded interval's end is still readable.
pub(crate) fn record_label(
    history: &str,
    prior: Option<String>,
    next: &str,
    revision: i64,
    floor: &mut i64,
) -> crate::Result<String> {
    let mut labels: Vec<PriorLabel> = serde_json::from_str(history)?;
    if prior.as_deref() != Some(next) && labels.last().is_none_or(|v| v.until != revision) {
        labels.push(PriorLabel {
            until: revision,
            label: prior,
        });
        if labels.len() > MAX_PRIOR_LABELS {
            *floor = (*floor).max(labels.remove(0).until);
        }
    }
    Ok(serde_json::to_string(&labels)?)
}

impl AdecShadow {
    pub(crate) fn at_snapshot(
        mut self,
        snapshot: Option<crate::DatasetSnapshot<'_>>,
        proposal_revision: i64,
        history: &str,
    ) -> crate::Result<Option<Self>> {
        if let Some(snapshot) = snapshot {
            if self.project_id != snapshot.project
                || self.kind.is_none()
                || proposal_revision > snapshot.revision
            {
                return Ok(None);
            }
            let labels: Vec<PriorLabel> = serde_json::from_str(history)?;
            if let Some(prior) = labels.into_iter().find(|v| v.until > snapshot.revision) {
                self.outcome_label = prior.label;
            }
        }
        Ok(Some(self))
    }
}

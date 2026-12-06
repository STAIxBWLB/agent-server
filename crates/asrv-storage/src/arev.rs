//! Review ledger rows read from `arev export --to jsonl` (agent-review.ledger-export/v1).
//!
//! Rows are text-free: finding prose and resolve rationales are never stored. Each
//! row keeps the exporting machine, the review project and a content hash of the
//! canonical export row.

/// One `record` row, keyed by `(project, packet, head, record)`.
pub struct ArevReview<'a> {
    pub packet_id: &'a str,
    pub head_sha: &'a str,
    pub record_id: &'a str,
    pub pr: Option<u64>,
    pub verdict: &'a str,
    pub at: &'a str,
    pub content_sha256: &'a str,
    /// The canonical export row as JSON, without text fields.
    pub row: &'a str,
}

/// One `resolve` row, keyed by `(project, finding, head, at)`.
pub struct ArevResolution<'a> {
    pub finding_id: &'a str,
    pub head_sha: &'a str,
    pub at: &'a str,
    pub disposition: &'a str,
    pub pr: Option<u64>,
    pub content_sha256: &'a str,
    pub row: &'a str,
}

/// Move the stored upstream cursor from `expected` to `next` in the same write.
pub struct ArevCursorAdvance<'a> {
    pub expected: Option<&'a str>,
    pub next: &'a str,
}

pub struct ArevIngest<'a> {
    pub machine_id: &'a str,
    pub project_id: &'a str,
    /// Cursor source, `arev:<project>`.
    pub source: &'a str,
    pub reviews: &'a [ArevReview<'a>],
    pub resolutions: &'a [ArevResolution<'a>],
    pub cursor: Option<ArevCursorAdvance<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArevConflict {
    /// A row with the same key already has a different content hash.
    Row,
    /// The stored cursor is not the one this collector started from.
    Cursor,
}

impl std::fmt::Display for ArevConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Row => "an arev row with the same key has different content",
            Self::Cursor => "the stored arev cursor moved since this export started",
        })
    }
}

impl std::error::Error for ArevConflict {}

pub(crate) fn validate(batch: &ArevIngest<'_>) -> crate::Result<()> {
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
        && batch.source == format!("arev:{}", batch.project_id)
        && batch.reviews.iter().all(|r| {
            text(r.packet_id)
                && text(r.head_sha)
                && text(r.record_id)
                && text(r.verdict)
                && text(r.at)
                && sha(r.content_sha256)
                && r.pr.is_none_or(|pr| pr > 0 && pr <= i64::MAX as u64)
        })
        && batch.resolutions.iter().all(|r| {
            text(r.finding_id)
                && text(r.head_sha)
                && text(r.at)
                && text(r.disposition)
                && sha(r.content_sha256)
                && r.pr.is_none_or(|pr| pr > 0 && pr <= i64::MAX as u64)
        })
        && batch.cursor.as_ref().is_none_or(|c| {
            !c.next.is_empty()
                && c.next.len() <= 64 * 1024
                && c.expected.is_none_or(|e| !e.is_empty())
        });
    if ok {
        Ok(())
    } else {
        Err(asrv_index::IndexError::Invalid("invalid arev ingest batch").into())
    }
}

pub(crate) fn pr(value: Option<u64>) -> Option<i64> {
    value.map(|pr| pr as i64)
}

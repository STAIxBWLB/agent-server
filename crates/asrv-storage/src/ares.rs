//! Study rows read from `ares study stream DIR --format jsonl --read-only`
//! (agent-research.study-stream/v1, agent-research v0.10.0).
//!
//! A complete snapshot replaces every row of its study, so removed claims and edges
//! disappear. Rows keep the producer's `private` marker. A study is its own scope.

/// One stream row. `row_key` identifies it within its study and type.
pub struct AresRow<'a> {
    /// `study`, `attempt`, `claim`, `edge` or `reference`.
    pub row_type: &'a str,
    pub row_key: &'a str,
    pub private: bool,
    pub content_sha256: &'a str,
    /// The canonical, text-free stream row as JSON.
    pub row: &'a str,
}

pub struct AresCursorAdvance<'a> {
    /// Cursor source, `ares-dir:<sha256 of the study directory>`.
    pub source: &'a str,
    pub expected: Option<&'a str>,
    pub next: &'a str,
    pub revision: i64,
}

pub struct AresSnapshot<'a> {
    pub machine_id: &'a str,
    /// The raw study.json UUID.
    pub study_id: &'a str,
    pub rows: &'a [AresRow<'a>],
    pub cursor: AresCursorAdvance<'a>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct AresReport {
    pub uploaded: usize,
    pub deduped: usize,
    pub removed: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AresConflict {
    /// The stored cursor is not the one this collector started from.
    Cursor,
    Ownership,
}

impl std::fmt::Display for AresConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Cursor => "the stored ares snapshot changed since this stream started",
            Self::Ownership => "the study or source is bound to a different collector",
        })
    }
}

impl std::error::Error for AresConflict {}

/// A lowercase hyphenated UUID, as written to study.json.
pub fn valid_study_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    bytes.len() == 36
        && bytes.iter().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => *b == b'-',
            _ => b.is_ascii_digit() || (b'a'..=b'f').contains(b),
        })
}

pub fn valid_ares_cursor(value: &str) -> bool {
    let Some((count, hash)) = value.strip_prefix("v1:").and_then(|v| v.split_once(':')) else {
        return false;
    };
    (1..=8).contains(&count.len())
        && (count.len() == 1 || !count.starts_with('0'))
        && count.bytes().all(|b| b.is_ascii_digit())
        && hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn validate(batch: &AresSnapshot<'_>) -> crate::Result<()> {
    let text =
        |value: &str| value.encode_utf16().count() <= 4096 && !value.chars().any(char::is_control);
    let sha = |value: &str| {
        value.len() == 64
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let ok = !batch.machine_id.trim().is_empty()
        && text(batch.machine_id)
        && valid_study_id(batch.study_id)
        && batch.rows.iter().filter(|r| r.row_type == "study").count() == 1
        && batch.rows.iter().all(|r| {
            matches!(
                r.row_type,
                "study" | "attempt" | "claim" | "edge" | "reference"
            ) && text(r.row_key)
                && sha(r.content_sha256)
        })
        && !batch.cursor.source.is_empty()
        && valid_ares_cursor(batch.cursor.next)
        && batch.cursor.expected.is_none_or(valid_ares_cursor);
    if ok {
        Ok(())
    } else {
        Err(asrv_index::IndexError::Invalid("invalid ares snapshot").into())
    }
}

/// One stored row, as read back for edge reconciliation and tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AresStoredRow {
    pub row_type: String,
    pub row_key: String,
    pub machine_id: String,
    pub private: bool,
    pub row: String,
}

pub(crate) fn flag(value: bool) -> i64 {
    i64::from(value)
}

pub(crate) fn lineage_edges<'a>(
    study_id: &str,
    rows: impl Iterator<Item = &'a str>,
) -> std::collections::BTreeSet<crate::LineageEdge> {
    #[derive(serde::Deserialize)]
    struct Endpoints {
        from: String,
        to: String,
        kind: String,
    }

    let scope = crate::LineageScope {
        kind: crate::ScopeKind::Study,
        id: study_id.into(),
    };
    rows.filter_map(|row| {
        let endpoints: Endpoints = serde_json::from_str(row).ok()?;
        let matches_kind = match endpoints.kind.as_str() {
            "claim-evidence" => {
                endpoints.to.starts_with("card:") || endpoints.to.starts_with("ev:")
            }
            "claim-attempt" => endpoints.to.starts_with("attempt:"),
            "claim-reference" => endpoints.to.starts_with("ref:"),
            _ => false,
        };
        if !matches_kind {
            return None;
        }
        let edge = crate::LineageEdge {
            from: crate::LineageNode {
                reference: format!("claim:{study_id}:{}", endpoints.from),
                scope: scope.clone(),
            },
            to: crate::LineageNode {
                reference: endpoints.to,
                scope: scope.clone(),
            },
        };
        (edge.from.valid() && edge.to.valid()).then_some(edge)
    })
    .collect()
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StudyTakeover {
    pub study_id: String,
    pub previous_machine_id: String,
    pub machine_id: String,
    pub changed_at: i64,
}

#[derive(Debug)]
pub struct StudyUnclaimed;

impl std::fmt::Display for StudyUnclaimed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the study has no ownership record")
    }
}

impl std::error::Error for StudyUnclaimed {}

//! `POST /v1/ingest/ares`: one complete study snapshot from
//! `ares study stream DIR --format jsonl --read-only` (agent-research.study-stream/v1,
//! agent-research v0.10.0).
//!
//! Rows are typed with unknown fields denied, so the free-text study `question` is
//! refused instead of stored; collectors strip it. A snapshot replaces every stored row
//! of its study and the lineage edges they attested. Every node uses the study scope,
//! never a project scope, because a study directory names no project.

use std::collections::BTreeSet;
use std::sync::Arc;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{
    AresConflict, AresCursorAdvance, AresRow, AresSnapshot, LineageEdge, LineageNode, LineageScope,
    ScopeKind, valid_study_id,
};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{IngestCounts, MAX_INGEST_ITEMS, error, machine_forbidden, valid_id};
use crate::{auth::Authenticated, http::AppState, unix_seconds};

pub const ARES_STREAM_SCHEMA: &str = "agent-research.study-stream/v1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresBundle {
    pub machine_id: String,
    pub study_id: String,
    /// `ares-dir:<sha256 of the canonical study directory path>`.
    pub source: String,
    pub rows: Vec<AresStreamRow>,
    /// Present only when the stream trailer was complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<AresCursor>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresCursor {
    pub expected: Option<String>,
    pub next: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum AresStreamRow {
    Study(AresStudyRow),
    Attempt(AresAttemptRow),
    Claim(AresClaimRow),
    Edge(AresEdgeRow),
    Reference(AresReferenceRow),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresStudyRow {
    pub study_id: String,
    pub mode: String,
    pub schema: String,
    pub private: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresAttemptRow {
    pub attempt_id: String,
    pub run: String,
    pub state: String,
    pub started_at: Option<String>,
    pub ended_at: Option<String>,
    pub outcome: Option<String>,
    pub schema: String,
    pub private: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresClaimRow {
    pub claim_id: String,
    pub claim_sha256: String,
    pub status: String,
    pub schema: String,
    pub private: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresEdgeRow {
    pub from: String,
    pub to: String,
    pub kind: String,
    pub schema: String,
    pub private: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AresReferenceRow {
    pub key: String,
    pub verified: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grade: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_at: Option<String>,
    pub schema: String,
    pub private: bool,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AresCounts {
    #[serde(flatten)]
    pub counts: IngestCounts,
    pub removed: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AresCursorQuery {
    machine_id: String,
    source: String,
}

#[derive(Serialize, Deserialize)]
pub struct AresCursorState {
    pub cursor: Option<String>,
}

/// The cursor source of one study directory: `ares-dir:` and 64 lowercase hex digits.
pub fn valid_ares_source(source: &str) -> bool {
    source.strip_prefix("ares-dir:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

impl AresStreamRow {
    fn schema(&self) -> &str {
        match self {
            Self::Study(r) => &r.schema,
            Self::Attempt(r) => &r.schema,
            Self::Claim(r) => &r.schema,
            Self::Edge(r) => &r.schema,
            Self::Reference(r) => &r.schema,
        }
    }

    fn private(&self) -> bool {
        match self {
            Self::Study(r) => r.private,
            Self::Attempt(r) => r.private,
            Self::Claim(r) => r.private,
            Self::Edge(r) => r.private,
            Self::Reference(r) => r.private,
        }
    }

    fn row_type(&self) -> &'static str {
        match self {
            Self::Study(_) => "study",
            Self::Attempt(_) => "attempt",
            Self::Claim(_) => "claim",
            Self::Edge(_) => "edge",
            Self::Reference(_) => "reference",
        }
    }

    fn row_key(&self) -> String {
        match self {
            Self::Study(r) => r.study_id.clone(),
            Self::Attempt(r) => r.attempt_id.clone(),
            Self::Claim(r) => r.claim_id.clone(),
            Self::Edge(r) => format!("{}|{}|{}", r.from, r.kind, r.to),
            Self::Reference(r) => r.key.clone(),
        }
    }

    fn hashed(&self) -> (String, String) {
        let json = serde_json::to_string(self).expect("typed rows serialize");
        (format!("{:x}", Sha256::digest(json.as_bytes())), json)
    }
}

fn row_valid(row: &AresStreamRow, study_id: &str) -> bool {
    row.schema() == ARES_STREAM_SCHEMA
        && match row {
            AresStreamRow::Study(r) => {
                r.study_id == study_id && matches!(r.mode.as_str(), "survey" | "experiment")
            }
            AresStreamRow::Edge(r) => matches!(
                r.kind.as_str(),
                "claim-evidence" | "claim-attempt" | "claim-reference"
            ),
            AresStreamRow::Claim(r) => {
                matches!(r.status.as_str(), "planned" | "evidenced" | "unresolved")
            }
            _ => true,
        }
}

pub fn screen_ares(
    row: &AresStreamRow,
    policy: &ScreenPolicy,
) -> Result<(), asrv_index::DropCounts> {
    let mut text: Vec<&str> = Vec::new();
    match row {
        AresStreamRow::Study(r) => text.extend([r.study_id.as_str(), &r.mode]),
        AresStreamRow::Attempt(r) => {
            text.extend([r.attempt_id.as_str(), &r.run, &r.state]);
            text.extend(r.started_at.as_deref());
            text.extend(r.ended_at.as_deref());
            text.extend(r.outcome.as_deref());
        }
        AresStreamRow::Claim(r) => text.extend([r.claim_id.as_str(), &r.claim_sha256, &r.status]),
        AresStreamRow::Edge(r) => text.extend([r.from.as_str(), &r.to, &r.kind]),
        AresStreamRow::Reference(r) => {
            text.push(&r.key);
            text.extend(r.grade.as_deref());
            text.extend(r.verified_at.as_deref());
        }
    }
    match screen_item(
        ScreenItem {
            text: &text,
            paths: &[],
        },
        policy,
    ) {
        ScreenOutcome::Accepted(_) => Ok(()),
        ScreenOutcome::Dropped(counts) => Err(counts),
    }
}

/// The lineage edge one edge row attests, from `claim:<studyId>:<claimId>` to the
/// card, attempt, evidence or reference node, both in the study scope.
pub fn ares_edge(study_id: &str, from: &str, to: &str) -> Option<LineageEdge> {
    let scope = LineageScope {
        kind: ScopeKind::Study,
        id: study_id.into(),
    };
    let edge = LineageEdge {
        from: LineageNode {
            reference: format!("claim:{study_id}:{from}"),
            scope: scope.clone(),
        },
        to: LineageNode {
            reference: to.into(),
            scope,
        },
    };
    (edge.from.valid() && edge.to.valid()).then_some(edge)
}

fn edges_of(study_id: &str, rows: impl Iterator<Item = (String, String)>) -> BTreeSet<LineageEdge> {
    rows.filter_map(|(from, to)| ares_edge(study_id, &from, &to))
        .collect()
}

pub(crate) async fn ingest_ares(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AresBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_ares_bundle"),
    };
    if !valid_id(&bundle.machine_id)
        || !valid_study_id(&bundle.study_id)
        || !valid_ares_source(&bundle.source)
        || bundle.rows.len() > MAX_INGEST_ITEMS
        || bundle
            .rows
            .iter()
            .filter(|row| matches!(row, AresStreamRow::Study(_)))
            .count()
            != 1
        || !bundle
            .rows
            .iter()
            .all(|row| row_valid(row, &bundle.study_id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_ares_bundle");
    }
    if !identity.can_write_machine(&bundle.machine_id) {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let response = tokio::task::spawn_blocking(move || {
        let mut counts = AresCounts::default();
        let accepted: Vec<&AresStreamRow> = bundle
            .rows
            .iter()
            .filter(|row| match screen_ares(row, &policy) {
                Ok(()) => true,
                Err(dropped) => {
                    counts.counts.add_drop(dropped);
                    false
                }
            })
            .collect();
        if !accepted
            .iter()
            .any(|row| matches!(row, AresStreamRow::Study(_)))
        {
            return Err(asrv_index::IndexError::Invalid("study row dropped").into());
        }
        let prepared: Vec<(&AresStreamRow, String, String, String)> = accepted
            .iter()
            .map(|row| {
                let (sha, json) = row.hashed();
                (*row, row.row_key(), sha, json)
            })
            .collect();
        let rows: Vec<AresRow> = prepared
            .iter()
            .map(|(row, key, sha, json)| AresRow {
                row_type: row.row_type(),
                row_key: key,
                private: row.private(),
                content_sha256: sha,
                row: json,
            })
            .collect();
        let fresh = edges_of(
            &bundle.study_id,
            accepted.iter().filter_map(|row| match row {
                AresStreamRow::Edge(r) => Some((r.from.clone(), r.to.clone())),
                _ => None,
            }),
        );
        let stale = edges_of(
            &bundle.study_id,
            state
                .storage
                .ares_rows(&bundle.study_id)?
                .into_iter()
                .filter(|r| r.row_type == "edge")
                .filter_map(|r| serde_json::from_str::<AresStreamRow>(&r.row).ok())
                .filter_map(|row| match row {
                    AresStreamRow::Edge(r) => Some((r.from, r.to)),
                    _ => None,
                }),
        );
        // Edges first: if the snapshot write fails the cursor has not moved, so a retry
        // sends the same snapshot and converges on the same edge set.
        for edge in stale.difference(&fresh) {
            state.storage.delete_lineage_edge(edge)?;
        }
        for edge in &fresh {
            state.storage.upsert_lineage_edge(edge)?;
        }
        let report = state.storage.ingest_ares(
            &AresSnapshot {
                machine_id: &bundle.machine_id,
                study_id: &bundle.study_id,
                rows: &rows,
                cursor: bundle.cursor.as_ref().map(|cursor| AresCursorAdvance {
                    source: &bundle.source,
                    expected: cursor.expected.as_deref(),
                    next: &cursor.next,
                }),
            },
            unix_seconds()?,
        )?;
        counts.counts.uploaded = report.uploaded;
        counts.counts.deduped = report.deduped;
        counts.removed = report.removed;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(counts)
    })
    .await;
    match response {
        Ok(Ok(counts)) => Json(counts).into_response(),
        Ok(Err(failure)) => match failure.downcast_ref::<AresConflict>() {
            Some(AresConflict::Cursor) => error(StatusCode::CONFLICT, "cursor_conflict"),
            None if failure.downcast_ref::<asrv_index::IndexError>().is_some() => {
                error(StatusCode::BAD_REQUEST, "invalid_ares_bundle")
            }
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn ares_cursor(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Query(query): Query<AresCursorQuery>,
) -> Response {
    if !valid_id(&query.machine_id) || !valid_ares_source(&query.source) {
        return error(StatusCode::BAD_REQUEST, "invalid_cursor_scope");
    }
    if !identity.can_write_machine(&query.machine_id) {
        return machine_forbidden();
    }
    let response = tokio::task::spawn_blocking(move || {
        state.storage.ares_cursor(&query.machine_id, &query.source)
    })
    .await;
    match response {
        Ok(Ok(cursor)) => Json(AresCursorState { cursor }).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

//! `POST /v1/ingest/ares`: one complete study snapshot from
//! `ares study stream DIR --format jsonl --read-only` (agent-research.study-stream/v1,
//! agent-research v0.10.0).
//!
//! Rows are typed with unknown fields denied, so the free-text study `question` is
//! refused instead of stored; collectors strip it. A snapshot replaces every stored row
//! of its study and the lineage edges they attested. Every node uses the study scope,
//! never a project scope, because a study directory names no project.

use std::sync::Arc;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{
    AresConflict, AresCursorAdvance, AresRow, AresSnapshot, valid_ares_cursor, valid_study_id,
};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{IngestCounts, MAX_INGEST_ITEMS, error, machine_forbidden, valid_id, valid_sha};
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
    pub revision: i64,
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
    study_id: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
pub struct AresCursorState {
    pub cursor: Option<String>,
    pub revision: i64,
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
                valid_sha(&r.claim_sha256)
                    && matches!(r.status.as_str(), "planned" | "evidenced" | "unresolved")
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

fn refusal(status: StatusCode, code: &str, cause: &str, next: &str) -> Response {
    (
        status,
        Json(serde_json::json!({"error":code,"cause":cause,"next":next})),
    )
        .into_response()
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
    let Some(cursor) = bundle.cursor.filter(|cursor| {
        valid_ares_cursor(&cursor.next) && cursor.expected.as_deref().is_none_or(valid_ares_cursor)
    }) else {
        return refusal(
            StatusCode::BAD_REQUEST,
            "invalid_ares_cursor",
            "the bundle lacks valid ares v0.10.0 cursors",
            "Rerun asrv push with the pinned ares version and a complete study stream.",
        );
    };
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    if !super::screen_envelope(
        &[&bundle.machine_id, &bundle.study_id, &bundle.source],
        &policy,
    ) {
        return super::envelope_refusal();
    }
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
        let report = state.storage.ingest_ares(
            &AresSnapshot {
                machine_id: &bundle.machine_id,
                study_id: &bundle.study_id,
                rows: &rows,
                cursor: AresCursorAdvance {
                    source: &bundle.source,
                    expected: cursor.expected.as_deref(),
                    next: &cursor.next,
                    revision: cursor.revision,
                },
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
            Some(AresConflict::Cursor) => refusal(
                StatusCode::CONFLICT,
                "cursor_conflict",
                "the stored snapshot changed since this collector read its cursor and revision",
                "Rerun asrv push to read the current cursor, revision and study settings.",
            ),
            Some(AresConflict::Ownership) => refusal(
                StatusCode::CONFLICT,
                "ares_ownership_conflict",
                "the study belongs to a different collector or the source is bound to another study",
                "Push from the owning collector. Ask the owner to run asrv study takeover --study UUID --machine NEW to transfer ownership.",
            ),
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
    if !valid_id(&query.machine_id)
        || !valid_ares_source(&query.source)
        || query
            .study_id
            .as_deref()
            .is_some_and(|id| !valid_study_id(id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_cursor_scope");
    }
    if !identity.can_write_machine(&query.machine_id) {
        return machine_forbidden();
    }
    let response = tokio::task::spawn_blocking(move || -> asrv_storage::Result<_> {
        if let Some(study_id) = query.study_id {
            // This lookup only describes a pending transfer for the named study.
            let revision = state
                .storage
                .ares_pending_revision(&study_id, &query.machine_id)?;
            return Ok(AresCursorState {
                cursor: None,
                revision: revision.unwrap_or(0),
            });
        }
        Ok(
            match state
                .storage
                .ares_cursor(&query.machine_id, &query.source)?
            {
                Some((cursor, revision)) => AresCursorState {
                    cursor: Some(cursor),
                    revision,
                },
                None => AresCursorState::default(),
            },
        )
    })
    .await;
    match response {
        Ok(Ok(state)) => Json(state).into_response(),
        Ok(Err(_)) | Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StudyTakeoverRequest {
    pub study_id: String,
    pub machine_id: String,
}

pub(crate) async fn take_over_study(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    request: Result<Json<StudyTakeoverRequest>, JsonRejection>,
) -> Response {
    use crate::vault::json_error;

    if identity != Authenticated::Owner {
        return json_error(
            StatusCode::FORBIDDEN,
            "owner_required",
            "Study takeover requires an owner bearer credential.",
            "Supply the owner bearer token to asrv study takeover.",
        );
    }
    let request = match request {
        Ok(Json(request)) if valid_study_id(&request.study_id) && valid_id(&request.machine_id) => {
            request
        }
        _ => {
            return json_error(
                StatusCode::BAD_REQUEST,
                "invalid_study_takeover",
                "A valid study UUID and machine ID are required.",
                "Supply the study UUID to --study and the destination machine ID to --machine.",
            );
        }
    };
    let unavailable = || {
        json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "storage_unavailable",
            "Study ownership could not be changed.",
            "Check server storage health and retry the takeover.",
        )
    };
    let Ok(policy) = state.write_screen_policy().await else {
        return unavailable();
    };
    if !super::screen_envelope(&[&request.study_id, &request.machine_id], &policy) {
        return super::envelope_refusal();
    }
    let result = tokio::task::spawn_blocking(move || {
        let _policy = policy;
        state
            .storage
            .take_over_study(&request.study_id, &request.machine_id, unix_seconds()?)
    })
    .await;
    match result {
        Ok(Ok(audit)) => Json(audit).into_response(),
        Ok(Err(error)) if error.is::<asrv_storage::StudyUnclaimed>() => json_error(
            StatusCode::NOT_FOUND,
            "study_unclaimed",
            "The study has no ownership record.",
            "Push a full snapshot from the intended machine to establish ownership.",
        ),
        _ => unavailable(),
    }
}

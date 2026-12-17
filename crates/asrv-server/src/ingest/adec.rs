//! `POST /v1/ingest/adec`: content-free shadow rows from `adec shadow export --format jsonl`
//! (agent-decide.shadow-export/v1, agent-decide v0.3.1).
//!
//! Each row kind is typed with unknown fields denied, so a row carrying prompt, state or
//! any other text-shaped field is refused. `pii` is kept as exported; `null` stays unknown.

use std::sync::Arc;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{AdecConflict, AdecCursorAdvance, AdecIngest, AdecOutcome, AdecProposal};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Number;
use sha2::{Digest, Sha256};

use super::legacy_float::{legacy_hashes, legacy_number};
use super::{IngestCounts, MAX_INGEST_ITEMS, error, machine_forbidden, valid_id, valid_project_id};
use crate::{auth::Authenticated, http::AppState, unix_seconds};

pub const ADEC_EXPORT_SCHEMA: &str = "agent-decide.shadow-export/v1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdecBundle {
    pub machine_id: String,
    pub project_id: String,
    pub rows: Vec<AdecRow>,
    /// Present only when the export trailer was complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<AdecCursor>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdecCursor {
    pub expected: Option<String>,
    pub next: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum AdecRow {
    Decision(AdecDecisionRow),
    Route(AdecRouteRow),
    Outcome(AdecOutcomeRow),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdecDecisionRow {
    pub v: u8,
    pub id: String,
    pub at: String,
    pub pii: Option<bool>,
    pub question_id: String,
    pub option_count: Number,
    pub options: Vec<String>,
    pub choice: Option<String>,
    pub margin: Number,
    pub abstain: bool,
    pub reason: String,
    pub provider: String,
    pub model: String,
    pub latency_ms: Number,
    pub state_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label_mass: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calibrated_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdecRouteRow {
    pub v: u8,
    pub id: String,
    pub at: String,
    pub pii: Option<bool>,
    pub policy_id: String,
    pub alias: Option<String>,
    pub effort: Option<String>,
    pub reason: String,
    pub rules: Vec<String>,
    pub fallback_applied: bool,
    pub pinned: bool,
    pub margin: Number,
    pub context_tokens: Number,
    pub evidence_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_ms: Option<Number>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_alias: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_effort: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AdecOutcomeRow {
    pub v: u8,
    pub id: String,
    pub at: String,
    pub pii: Option<bool>,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub upstream_status: Option<Number>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AdecCursorQuery {
    machine_id: String,
    project_id: String,
}

#[derive(Serialize, Deserialize)]
pub struct AdecCursorState {
    pub cursor: Option<String>,
}

pub fn adec_source(project_id: &str) -> String {
    format!("adec:{project_id}")
}

/// An exported token: single-line, without whitespace. Prose never fits. Upstream bounds
/// most IDs at 64 characters; model and version are unbounded there, so allow 400.
fn token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 400
        && !value.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn row_valid(row: &AdecRow) -> bool {
    let (v, id, at) = match row {
        AdecRow::Decision(r) => (r.v, &r.id, &r.at),
        AdecRow::Route(r) => (r.v, &r.id, &r.at),
        AdecRow::Outcome(r) => (r.v, &r.id, &r.at),
    };
    let fields: Vec<&str> = match row {
        AdecRow::Decision(r) => [
            &r.question_id,
            &r.reason,
            &r.provider,
            &r.model,
            &r.state_sha256,
        ]
        .into_iter()
        .map(String::as_str)
        .chain(r.options.iter().map(String::as_str))
        .chain(r.choice.as_deref())
        .chain(r.version.as_deref())
        .chain(r.calibrated_at.as_deref())
        .chain(r.current.as_deref())
        .chain(r.tags.iter().flatten().map(String::as_str))
        .collect(),
        AdecRow::Route(r) => [&r.policy_id, &r.reason, &r.evidence_sha256]
            .into_iter()
            .map(String::as_str)
            .chain(r.rules.iter().map(String::as_str))
            .chain(r.alias.as_deref())
            .chain(r.effort.as_deref())
            .chain(r.turn_id_sha256.as_deref())
            .chain(r.provider.as_deref())
            .chain(r.model.as_deref())
            .chain(r.version.as_deref())
            .chain(r.current_alias.as_deref())
            .chain(r.current_effort.as_deref())
            .collect(),
        AdecRow::Outcome(r) => std::iter::once(r.label.as_str())
            .chain(r.identity_sha256.as_deref())
            .collect(),
    };
    v == 1
        && id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && token(at)
        && fields.into_iter().all(token)
}

pub fn screen_adec(row: &AdecRow, policy: &ScreenPolicy) -> Result<(), asrv_index::DropCounts> {
    let json = serde_json::to_value(row).expect("typed rows serialize");
    let mut text = Vec::new();
    let mut pending = vec![&json];
    while let Some(value) = pending.pop() {
        match value {
            serde_json::Value::String(s) => text.push(s.as_str()),
            serde_json::Value::Array(items) => pending.extend(items),
            serde_json::Value::Object(map) => pending.extend(map.values()),
            _ => {}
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

fn hashed<T: Serialize>(row: &T) -> (String, String) {
    let json = serde_json::to_string(row).expect("typed rows serialize");
    (format!("{:x}", Sha256::digest(json.as_bytes())), json)
}

fn replay_hashes(row: &AdecRow) -> Vec<String> {
    // The canonical proposal/outcome hash excludes the enum's kind tag.
    // Evaluate every field, even when an earlier value changed.
    match row {
        AdecRow::Decision(r) => legacy_hashes(r, |r| {
            legacy_number(&mut r.margin)
                | legacy_number(&mut r.latency_ms)
                | legacy_number(&mut r.option_count)
                | r.label_mass.as_mut().is_some_and(legacy_number)
        }),
        AdecRow::Route(r) => legacy_hashes(r, |r| {
            legacy_number(&mut r.margin)
                | legacy_number(&mut r.context_tokens)
                | r.latency_ms.as_mut().is_some_and(legacy_number)
        }),
        AdecRow::Outcome(r) => {
            legacy_hashes(r, |r| r.upstream_status.as_mut().is_some_and(legacy_number))
        }
    }
}

pub(crate) async fn ingest_adec(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AdecBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_adec_bundle"),
    };
    if !valid_id(&bundle.machine_id)
        || !valid_project_id(&bundle.project_id)
        || bundle.rows.len() > MAX_INGEST_ITEMS
        || !bundle.rows.iter().all(row_valid)
    {
        return error(StatusCode::BAD_REQUEST, "invalid_adec_bundle");
    }
    if !identity.can_write_machine(&bundle.machine_id) {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    if !super::screen_envelope(&[&bundle.machine_id, &bundle.project_id], &policy) {
        return super::envelope_refusal();
    }
    let response = tokio::task::spawn_blocking(move || {
        let mut counts = IngestCounts::default();
        let accepted: Vec<&AdecRow> = bundle
            .rows
            .iter()
            .filter(|row| match screen_adec(row, &policy) {
                Ok(()) => true,
                Err(dropped) => {
                    counts.add_drop(dropped);
                    false
                }
            })
            .collect();
        let hashes: Vec<_> = accepted
            .iter()
            .map(|row| {
                let (sha, json) = match row {
                    AdecRow::Decision(r) => hashed(r),
                    AdecRow::Route(r) => hashed(r),
                    AdecRow::Outcome(r) => hashed(r),
                };
                (sha, json, replay_hashes(row))
            })
            .collect();
        let margins: Vec<String> = accepted
            .iter()
            .map(|row| match row {
                AdecRow::Decision(r) => r.margin.to_string(),
                AdecRow::Route(r) => r.margin.to_string(),
                AdecRow::Outcome(_) => String::new(),
            })
            .collect();
        let mut proposals = Vec::new();
        let mut outcomes = Vec::new();
        for ((row, (sha, json, legacy_sha256)), margin) in
            accepted.iter().zip(&hashes).zip(&margins)
        {
            match row {
                AdecRow::Decision(r) => proposals.push(AdecProposal {
                    shadow_id: &r.id,
                    kind: "decision",
                    at: &r.at,
                    pii: r.pii,
                    subject_id: &r.question_id,
                    choice: r.choice.as_deref(),
                    effort: None,
                    margin,
                    abstain: Some(r.abstain),
                    fallback_applied: None,
                    content_sha256: sha,
                    legacy_sha256,
                    row: json,
                }),
                AdecRow::Route(r) => proposals.push(AdecProposal {
                    shadow_id: &r.id,
                    kind: "route",
                    at: &r.at,
                    pii: r.pii,
                    subject_id: &r.policy_id,
                    choice: r.alias.as_deref(),
                    effort: r.effort.as_deref(),
                    margin,
                    abstain: None,
                    fallback_applied: Some(r.fallback_applied),
                    content_sha256: sha,
                    legacy_sha256,
                    row: json,
                }),
                AdecRow::Outcome(r) => outcomes.push(AdecOutcome {
                    shadow_id: &r.id,
                    at: &r.at,
                    label: &r.label,
                    content_sha256: sha,
                    legacy_sha256,
                }),
            }
        }
        let source = adec_source(&bundle.project_id);
        let report = state.storage.ingest_adec(
            &AdecIngest {
                machine_id: &bundle.machine_id,
                project_id: &bundle.project_id,
                source: &source,
                proposals: &proposals,
                outcomes: &outcomes,
                cursor: bundle.cursor.as_ref().map(|cursor| AdecCursorAdvance {
                    expected: cursor.expected.as_deref(),
                    next: &cursor.next,
                }),
            },
            unix_seconds()?,
        )?;
        counts.uploaded = report.uploaded;
        counts.deduped = report.deduped;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(counts)
    })
    .await;
    match response {
        Ok(Ok(counts)) => Json(counts).into_response(),
        Ok(Err(failure)) => match failure.downcast_ref::<AdecConflict>() {
            Some(AdecConflict::Cursor) => error(StatusCode::CONFLICT, "cursor_conflict"),
            Some(AdecConflict::Row) => error(StatusCode::CONFLICT, "entry_conflict"),
            None if failure.downcast_ref::<asrv_index::IndexError>().is_some() => {
                error(StatusCode::BAD_REQUEST, "invalid_adec_bundle")
            }
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn adec_cursor(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Query(query): Query<AdecCursorQuery>,
) -> Response {
    if !valid_id(&query.machine_id) || !valid_project_id(&query.project_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_cursor_scope");
    }
    if !identity.can_write_machine(&query.machine_id) {
        return machine_forbidden();
    }
    let response = tokio::task::spawn_blocking(move || {
        state
            .storage
            .adec_cursor(&query.machine_id, &adec_source(&query.project_id))
    })
    .await;
    match response {
        Ok(Ok(cursor)) => Json(AdecCursorState { cursor }).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub fn adec_row_valid(row: &AdecRow) -> bool {
    row_valid(row)
}

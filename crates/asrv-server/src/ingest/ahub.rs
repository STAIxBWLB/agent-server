//! `POST /v1/ingest/ahub`: content-free hub event rows from
//! `ahub export --format jsonl --read-only` (agent-hub.events-export/v1, agent-hub v0.58.0+).
//!
//! Rows are typed with unknown fields denied, so an export that starts carrying event
//! text is refused instead of stored. Each row is attributed to the stamped machine,
//! the exporting project, the event-log epoch and the content hash of its canonical
//! form. The hub's own stores are only read through the export.

use std::sync::Arc;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{AhubConflict, AhubCursorAdvance, AhubEvent, AhubIngest};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{IngestCounts, MAX_INGEST_ITEMS, error, machine_forbidden, valid_id, valid_project_id};
use crate::{auth::Authenticated, http::AppState, unix_seconds};

pub const AHUB_EXPORT_SCHEMA: &str = "agent-hub.events-export/v1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubBundle {
    pub machine_id: String,
    pub project_id: String,
    pub rows: Vec<AhubRow>,
    /// Present only when the collector may move the stored cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<AhubCursor>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubCursor {
    pub expected: Option<String>,
    pub next: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubRow {
    pub schema: String,
    pub project_id: String,
    pub epoch: String,
    pub offset: u64,
    pub at: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<AhubUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adec_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adec_applied: Option<bool>,
    pub pii: bool,
    pub private: bool,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AhubCursorQuery {
    machine_id: String,
    project_id: String,
}

#[derive(Serialize, Deserialize)]
pub struct AhubCursorState {
    pub cursor: Option<String>,
}

pub fn ahub_source(project_id: &str) -> String {
    format!("ahub:{project_id}")
}

/// Schema, project and stream identity of one exported row.
pub fn ahub_row_valid(row: &AhubRow, project: &str) -> bool {
    row.schema == AHUB_EXPORT_SCHEMA
        && row.project_id == project
        && row.epoch.len() == 32
        && row
            .epoch
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && row.offset <= i64::MAX as u64
        && row.task_id.is_none_or(|id| id > 0 && id <= i64::MAX as u64)
        && (!row.pii
            || row.event.is_none()
                && row.state.is_none()
                && row.class.is_none()
                && row.provider.is_none()
                && row.served_model.is_none()
                && row.adec_id.is_none()
                && row.adec_applied.is_none())
        && row
            .event
            .as_deref()
            .is_none_or(|event| row.kind == "task" && TASK_EVENTS.contains(&event))
        && row
            .state
            .as_deref()
            .is_none_or(|state| row.kind == "task" && TASK_STATES.contains(&state))
        && row
            .class
            .as_deref()
            .is_none_or(|class| row.kind == "task" && TASK_CLASSES.contains(&class))
        && row
            .provider
            .as_deref()
            .is_none_or(|value| row.kind == "usage" && valid_model_label(value))
        && row
            .served_model
            .as_deref()
            .is_none_or(|value| row.kind == "usage" && valid_model_label(value))
        && row.adec_id.as_deref().is_none_or(|id| {
            row.kind == "route"
                && id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        && (row.adec_applied.is_none() || row.adec_id.is_some())
}

const TASK_EVENTS: &[&str] = &[
    "proposed",
    "backlogged",
    "backlog pulled",
    "backlog returned",
    "backlog returned untouched",
    "planned",
    "reserved",
    "released",
    "ready",
    "ready held",
    "blocked",
    "assigned",
    "reassigned",
    "unassigned",
    "escalated",
    "accepted",
    "declined",
    "idle sweep",
    "done",
    "done (checking)",
    "check passed",
    "check failed",
    "check interrupted",
    "check run passed",
    "check run failed",
    "integration requested",
    "integration unresolved",
    "integrated",
    "reviewer changed",
    "reviewer unavailable",
    "arev retry",
    "wait recorded",
    "approved",
    "changes_requested",
    "reopened",
    "cancelled",
    "merge observed",
    "merged outside the hub",
];

const TASK_STATES: &[&str] = &[
    "backlog",
    "proposed",
    "in_progress",
    "in_review",
    "approved",
    "changes_requested",
    "cancelled",
];

const TASK_CLASSES: &[&str] = &[
    "plan",
    "implement",
    "bulk_edit",
    "test",
    "review",
    "summarize",
    "triage",
];

fn valid_model_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 160
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:/+@-".contains(&byte))
}

pub fn screen_ahub(row: &AhubRow, policy: &ScreenPolicy) -> Result<(), asrv_index::DropCounts> {
    let mut text: Vec<&str> = vec![&row.epoch, &row.at, &row.kind];
    text.extend(row.turn_id.as_deref());
    text.extend(row.provider.as_deref());
    text.extend(row.served_model.as_deref());
    text.extend(row.adec_id.as_deref());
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

fn content_hash(row: &AhubRow) -> (String, String) {
    let json = serde_json::to_string(row).expect("typed rows serialize");
    (format!("{:x}", Sha256::digest(json.as_bytes())), json)
}

pub(crate) async fn ingest_ahub(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AhubBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle"),
    };
    if !valid_id(&bundle.machine_id)
        || !valid_project_id(&bundle.project_id)
        || bundle.rows.len() > MAX_INGEST_ITEMS
        || !bundle
            .rows
            .iter()
            .all(|row| ahub_row_valid(row, &bundle.project_id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle");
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
        let accepted: Vec<&AhubRow> = bundle
            .rows
            .iter()
            .filter(|row| match screen_ahub(row, &policy) {
                Ok(()) => true,
                Err(dropped) => {
                    counts.add_drop(dropped);
                    false
                }
            })
            .collect();
        let hashed: Vec<(String, String)> = accepted.iter().map(|row| content_hash(row)).collect();
        let events: Vec<AhubEvent<'_>> = accepted
            .iter()
            .zip(&hashed)
            .map(|(row, (sha, json))| AhubEvent {
                epoch: &row.epoch,
                offset: row.offset,
                at: &row.at,
                kind: &row.kind,
                task_id: row.task_id,
                turn_id: row.turn_id.as_deref(),
                pii: row.pii,
                private: row.private,
                content_sha256: sha,
                row: json,
            })
            .collect();
        let source = ahub_source(&bundle.project_id);
        let report = state.storage.ingest_ahub(
            &AhubIngest {
                machine_id: &bundle.machine_id,
                project_id: &bundle.project_id,
                source: &source,
                events: &events,
                cursor: bundle.cursor.as_ref().map(|cursor| AhubCursorAdvance {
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
        Ok(Err(failure)) => match failure.downcast_ref::<AhubConflict>() {
            Some(AhubConflict::Cursor) => error(StatusCode::CONFLICT, "cursor_conflict"),
            Some(AhubConflict::Row) => error(StatusCode::CONFLICT, "entry_conflict"),
            None if failure.downcast_ref::<asrv_index::IndexError>().is_some() => {
                error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle")
            }
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn ahub_cursor(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Query(query): Query<AhubCursorQuery>,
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
            .ahub_cursor(&query.machine_id, &ahub_source(&query.project_id))
    })
    .await;
    match response {
        Ok(Ok(cursor)) => Json(AhubCursorState { cursor }).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V058_PAGE: &str =
        include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-page.jsonl");
    const V062_PAGE: &str =
        include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl");
    const ROTATED_PAGE: &str =
        include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-rotated.jsonl");

    /// Content hashes of the pre-#115 fixture rows, pinned so optional ADEc fields
    /// never change the hash of a row that lacks them.
    const LEGACY_HASHES: &[&str] = &[
        "391c64f2690ebac0a8dc19a48f3b01ef9d1546cd44eb6e89837c22a5ed9dbe79",
        "e9180d420624c29c893cfafcc6f2536cc08f88dbe3942b352352447ae2125018",
        "5ad0d9f6a0515c1a79ac6451f7efe17338e6697a8d451a4a7206cb700f3f80be",
        "d8d0fdc437c7257971a0ac06a833022299176561031c76d2ece6bc1bc1338678",
        "9ee13ddec23f8cf1eab1282524a5e7a7e45b3ee16530cbc9feefb2a88d4af9fb",
        "9bdfc75e3528b3d1c2a1703b7561fe4ed7723dcb6d4293602c9f93ff9af5c202",
        "e3b545f94f1bcf327e6423e3c5fb0cd8d02799535bab09365cbbc1b97067f112",
        "ef22d6482602f1035f2d2361a533560ca34189178354086b21c4b2b244c59080",
    ];

    #[test]
    fn legacy_fixture_rows_keep_their_content_hashes() {
        let hashes: Vec<String> = V058_PAGE
            .lines()
            .chain(V062_PAGE.lines())
            .chain(ROTATED_PAGE.lines())
            .filter(|line| !line.contains(r#""type":"trailer""#))
            .map(|line| {
                let row: AhubRow = serde_json::from_str(line).unwrap();
                let (hash, json) = content_hash(&row);
                assert_eq!(json, line);
                hash
            })
            .collect();
        assert_eq!(hashes, LEGACY_HASHES);
    }
}

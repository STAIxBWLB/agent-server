//! `POST /v1/ingest/ahub/execution`: opt-in execution evidence, contract version 1 (#144).
//!
//! No released producer emits these rows yet, so collection stays off until `ahubExecution`
//! in `config.json` names the contract version. Identity parts are opaque integers and every
//! other field is an enum, a number or a position, so a row cannot carry a log, a prompt or
//! a path. The event export and its rows, hashes and errors live in `ahub.rs`, untouched.

use std::sync::Arc;

use asrv_storage::{
    AhubConflict, AhubCursorAdvance, AhubExecution, AhubExecutionIngest, ahub_execution_source,
};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{
    IngestCounts, MAX_INGEST_ITEMS, ahub::AhubCursor, error, is_lower_hex, machine_forbidden,
    valid_id, valid_project_id,
};
use crate::{auth::Authenticated, http::AppState, unix_seconds};

const EXECUTION_SCHEMA: &str = "asrv.ahub-execution/v1";
const MAX_CURSOR: usize = 512;
const INVALID: &str = "invalid_execution_bundle";

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Config {
    ahub_execution: Option<String>,
}

/// An opaque identity part or a measurement: an integer from 1 to 2^31.
#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(try_from = "u32")]
struct Count(u32);

impl TryFrom<u32> for Count {
    type Error = &'static str;

    fn try_from(value: u32) -> Result<Self, Self::Error> {
        if (1..=1 << 31).contains(&value) {
            Ok(Self(value))
        } else {
            Err("out of range")
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    Single,
    Slice,
    Race,
    Mixed,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Outcome {
    Pass,
    Fail,
    Lost,
    Deferred,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Privacy {
    Public,
}

/// The field order is the canonical form that `content_sha256` covers. Do not reorder.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionRow {
    epoch: String,
    offset: u64,
    task: Count,
    goal: Count,
    owner: Count,
    attempt: Count,
    head: Count,
    verifier: Count,
    environment: Count,
    mode: Mode,
    state: Outcome,
    #[serde(deserialize_with = "present")]
    ms: Option<Count>,
    #[serde(deserialize_with = "present")]
    tokens: Option<Count>,
    privacy: Privacy,
}

/// Unlike a plain `Option` field, `null` is accepted but a missing key is refused.
fn present<'de, D: Deserializer<'de>>(input: D) -> Result<Option<Count>, D::Error> {
    Option::deserialize(input)
}

impl ExecutionRow {
    fn attempt_sha256(&self) -> String {
        sha256(&[
            self.task,
            self.goal,
            self.owner,
            self.attempt,
            self.verifier,
        ])
        .0
    }
}

fn sha256(value: &impl Serialize) -> (String, String) {
    let json = serde_json::to_string(value).expect("typed rows serialize");
    (format!("{:x}", Sha256::digest(json.as_bytes())), json)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExecutionBundle {
    schema: String,
    machine_id: String,
    project_id: String,
    rows: Vec<ExecutionRow>,
    #[serde(default)]
    cursor: Option<AhubCursor>,
}

impl ExecutionBundle {
    fn valid(&self) -> bool {
        self.schema == EXECUTION_SCHEMA
            && valid_id(&self.machine_id)
            && valid_project_id(&self.project_id)
            && self.rows.len() <= MAX_INGEST_ITEMS
            && self.rows.iter().all(|row| {
                row.epoch.len() == 32 && is_lower_hex(&row.epoch) && row.offset <= i64::MAX as u64
            })
            && self.cursor.as_ref().is_none_or(|cursor| {
                valid_cursor(&cursor.next) && cursor.expected.as_deref().is_none_or(valid_cursor)
            })
    }

    /// Every caller-chosen text in the bundle.
    fn texts(&self) -> Vec<&str> {
        let mut texts = vec![self.machine_id.as_str(), self.project_id.as_str()];
        texts.extend(self.rows.iter().map(|row| row.epoch.as_str()));
        texts.extend(self.cursor.iter().map(|cursor| cursor.next.as_str()));
        texts
    }
}

fn valid_cursor(value: &str) -> bool {
    (1..=MAX_CURSOR).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:=-".contains(&byte))
}

/// Refuse unless the operator opted in to this contract version. Read per request, like the
/// other optional sections of `config.json`.
async fn require_opt_in(state: &AppState) -> Result<(), Box<Response>> {
    let data_dir = state.data_dir.clone();
    let config =
        tokio::task::spawn_blocking(move || crate::lineage::load_section::<Config>(&data_dir))
            .await
            .ok()
            .flatten();
    let (status, code, cause, next) = match config {
        Some(Config {
            ahub_execution: Some(schema),
        }) if schema == EXECUTION_SCHEMA => return Ok(()),
        Some(Config {
            ahub_execution: None,
        }) => (
            StatusCode::FORBIDDEN,
            "execution_evidence_disabled",
            "execution evidence collection is off on this server",
            "Set ahubExecution to asrv.ahub-execution/v1 in the server's config.json to turn it on.",
        ),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            "invalid_execution_config",
            "the server's config.json is unreadable or names an unsupported ahubExecution version",
            "Set ahubExecution to asrv.ahub-execution/v1, or remove it to turn collection off.",
        ),
    };
    Err(Box::new(
        (
            status,
            Json(json!({"error": code, "cause": cause, "next": next})),
        )
            .into_response(),
    ))
}

pub(crate) async fn ingest_ahub_execution(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<ExecutionBundle>, JsonRejection>,
) -> Response {
    if let Err(refusal) = require_opt_in(&state).await {
        return *refusal;
    }
    // Rejections stay generic: the decoder's own message can quote the refused value.
    let bundle = match input {
        Ok(Json(bundle)) if bundle.valid() => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        _ => return error(StatusCode::BAD_REQUEST, INVALID),
    };
    if !identity.can_write_machine(&bundle.machine_id) {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let response = tokio::task::spawn_blocking(move || {
        if !super::screen_envelope(&bundle.texts(), &policy) {
            return Ok(super::envelope_refusal());
        }
        let hashed: Vec<_> = bundle
            .rows
            .iter()
            .map(|row| (row.attempt_sha256(), sha256(row)))
            .collect();
        let rows: Vec<_> = bundle
            .rows
            .iter()
            .zip(&hashed)
            .map(
                |(row, (attempt_sha256, (content_sha256, json)))| AhubExecution {
                    epoch: &row.epoch,
                    offset: row.offset,
                    attempt_sha256,
                    content_sha256,
                    row: json,
                },
            )
            .collect();
        let report = state.storage.ingest_ahub_executions(
            &AhubExecutionIngest {
                machine_id: &bundle.machine_id,
                project_id: &bundle.project_id,
                rows: &rows,
                cursor: bundle.cursor.as_ref().map(|cursor| AhubCursorAdvance {
                    expected: cursor.expected.as_deref(),
                    next: &cursor.next,
                }),
            },
            unix_seconds()?,
        )?;
        let counts = IngestCounts {
            uploaded: report.uploaded,
            deduped: report.deduped,
            ..Default::default()
        };
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Json(counts).into_response())
    })
    .await;
    match response {
        Ok(Ok(response)) => response,
        Ok(Err(failure)) => match failure.downcast_ref::<AhubConflict>() {
            Some(AhubConflict::Cursor) => error(StatusCode::CONFLICT, "cursor_conflict"),
            Some(AhubConflict::Row) => error(StatusCode::CONFLICT, "entry_conflict"),
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExecutionCursorQuery {
    machine_id: String,
    project_id: String,
}

/// The stored cursor and the contract version this server accepts.
pub(crate) async fn ahub_execution_cursor(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Query(query): Query<ExecutionCursorQuery>,
) -> Response {
    if let Err(refusal) = require_opt_in(&state).await {
        return *refusal;
    }
    if !valid_id(&query.machine_id) || !valid_project_id(&query.project_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_cursor_scope");
    }
    if !identity.can_write_machine(&query.machine_id) {
        return machine_forbidden();
    }
    let response = tokio::task::spawn_blocking(move || {
        state
            .storage
            .ahub_cursor(&query.machine_id, &ahub_execution_source(&query.project_id))
    })
    .await;
    match response {
        Ok(Ok(cursor)) => {
            Json(json!({"schema": EXECUTION_SCHEMA, "cursor": cursor})).into_response()
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

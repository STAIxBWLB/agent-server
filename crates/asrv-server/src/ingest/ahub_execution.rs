//! `POST /v1/ingest/ahub/execution`: opt-in execution evidence, contract version 1 (#144).
//!
//! No released producer emits these rows yet, so collection stays off until `ahubExecution`
//! in `config.json` names the contract version. Identity parts are opaque integers and every
//! other field is an enum, a number or a position, so a row cannot carry a log, a prompt or
//! a path. The event export and its rows, hashes and errors live in `ahub.rs`, untouched.

use std::sync::Arc;

use asrv_storage::{
    AhubConflict, AhubCursorAdvance, AhubExecution, AhubExecutionIngest, ahub_execution_source,
    valid_execution_cursor, valid_execution_project,
};
use axum::{
    Extension, Json,
    extract::{
        Query, State,
        rejection::{JsonRejection, QueryRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{
    Deserialize, Deserializer, Serialize,
    de::{DeserializeOwned, IntoDeserializer, MapAccess, Visitor, value::MapAccessDeserializer},
};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{
    IngestCounts, MAX_INGEST_ITEMS, ahub::AhubCursor, is_lower_hex, machine_forbidden, valid_id,
};
use crate::{auth::Authenticated, http::AppState, unix_seconds};

const EXECUTION_SCHEMA: &str = "asrv.ahub-execution/v1";

/// A JSON object. A derived struct alone also accepts its fields as a positional array.
#[derive(Default)]
pub(crate) struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(input: D) -> Result<Self, D::Error> {
        struct Fields<T>(std::marker::PhantomData<T>);

        impl<'de, T: Deserialize<'de>> Visitor<'de> for Fields<T> {
            type Value = Object<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object")
            }

            fn visit_map<M: MapAccess<'de>>(self, map: M) -> Result<Object<T>, M::Error> {
                T::deserialize(MapAccessDeserializer::new(map)).map(Object)
            }
        }
        input.deserialize_map(Fields(std::marker::PhantomData))
    }
}

/// A string naming an enum value. A derived enum alone also accepts `{"value": null}`.
fn word<'de, D: Deserializer<'de>, T: DeserializeOwned>(input: D) -> Result<T, D::Error> {
    T::deserialize(String::deserialize(input)?.into_deserializer())
}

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
    #[serde(deserialize_with = "word")]
    mode: Mode,
    #[serde(deserialize_with = "word")]
    state: Outcome,
    #[serde(deserialize_with = "present")]
    ms: Option<Count>,
    #[serde(deserialize_with = "present")]
    tokens: Option<Count>,
    #[serde(deserialize_with = "word")]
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

/// A field that may be left out but not sent as `null`.
fn given<'de, D: Deserializer<'de>, T: Deserialize<'de>>(input: D) -> Result<Option<T>, D::Error> {
    T::deserialize(input).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ExecutionBundle {
    schema: String,
    machine_id: String,
    project_id: String,
    rows: Vec<Object<ExecutionRow>>,
    #[serde(default, deserialize_with = "given")]
    cursor: Option<Object<AhubCursor>>,
}

impl ExecutionBundle {
    fn valid(&self) -> bool {
        self.schema == EXECUTION_SCHEMA
            && valid_id(&self.machine_id)
            && valid_execution_project(&self.project_id)
            && self.rows.len() <= MAX_INGEST_ITEMS
            && self.rows.iter().all(|Object(row)| {
                row.epoch.len() == 32 && is_lower_hex(&row.epoch) && row.offset <= i64::MAX as u64
            })
            && self.advance().as_ref().is_none_or(valid_execution_cursor)
    }

    fn advance(&self) -> Option<AhubCursorAdvance<'_>> {
        self.cursor
            .as_ref()
            .map(|Object(cursor)| AhubCursorAdvance {
                expected: cursor.expected.as_deref(),
                next: &cursor.next,
            })
    }
}

/// Every error of the two routes, with a fixed cause and next step. A decoder's own message
/// can quote the refused value, so it is never passed on.
fn refusal(status: StatusCode, code: &'static str) -> Response {
    let (cause, next) = match code {
        "execution_evidence_disabled" => (
            "execution evidence collection is off on this server",
            "Set ahubExecution to asrv.ahub-execution/v1 in the server's config.json to turn it on.",
        ),
        "invalid_execution_config" => (
            "the server's config.json is unreadable or names an unsupported ahubExecution version",
            "Set ahubExecution to asrv.ahub-execution/v1, or remove it to turn collection off.",
        ),
        "invalid_execution_bundle" => (
            "the bundle or one of its rows does not follow asrv.ahub-execution/v1, or a row matched the screening policy; nothing was stored",
            "Correct the refused row or the bundle fields and send the whole bundle again.",
        ),
        "bundle_too_large" => (
            "the request body is over the server's upload limit; nothing was stored",
            "Send fewer rows per request.",
        ),
        "entry_conflict" => (
            "a row reuses a stored offset or attempt with different content; nothing was stored",
            "Resend the original row unchanged, or report the new result under a new attempt and offset.",
        ),
        "cursor_conflict" => (
            "the expected cursor is not the stored one; nothing was stored",
            "Read the current cursor from GET /v1/ingest/ahub/execution/cursor and continue from it.",
        ),
        "invalid_cursor_scope" => (
            "the query must hold exactly one valid machineId and one valid projectId",
            "Send machineId and projectId as used in the bundle, and nothing else.",
        ),
        _ => (
            "the server could not read or write its storage",
            "Retry later. If it persists, ask the server's operator to check its storage.",
        ),
    };
    (
        status,
        Json(json!({"error": code, "cause": cause, "next": next})),
    )
        .into_response()
}

fn invalid_bundle() -> Response {
    refusal(StatusCode::BAD_REQUEST, "invalid_execution_bundle")
}

fn unavailable() -> Response {
    refusal(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable")
}

/// Refuse unless the operator opted in to this contract version. Read per request, like the
/// other optional sections of `config.json`.
async fn require_opt_in(state: &AppState) -> Result<(), Box<Response>> {
    let data_dir = state.data_dir.clone();
    let config = tokio::task::spawn_blocking(move || {
        crate::lineage::load_section::<Object<Config>>(&data_dir)
    })
    .await
    .ok()
    .flatten();
    let (status, code) = match config.map(|Object(config)| config.ahub_execution) {
        Some(Some(schema)) if schema == EXECUTION_SCHEMA => return Ok(()),
        Some(None) => (StatusCode::FORBIDDEN, "execution_evidence_disabled"),
        _ => (StatusCode::SERVICE_UNAVAILABLE, "invalid_execution_config"),
    };
    Err(Box::new(refusal(status, code)))
}

pub(crate) async fn ingest_ahub_execution(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<Object<ExecutionBundle>>, JsonRejection>,
) -> Response {
    if let Err(refusal) = require_opt_in(&state).await {
        return *refusal;
    }
    let bundle = match input {
        Ok(Json(Object(bundle))) if bundle.valid() => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return refusal(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        _ => return invalid_bundle(),
    };
    if !identity.can_write_machine(&bundle.machine_id) {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return unavailable();
    };
    let response = tokio::task::spawn_blocking(move || {
        // `expected` is only compared, never stored. Refusing it would strand a stream whose
        // stored cursor a later policy matches.
        let mut envelope = vec![bundle.machine_id.as_str(), &bundle.project_id];
        envelope.extend(bundle.advance().map(|cursor| cursor.next));
        if !super::screen_envelope(&envelope, &policy) {
            return Ok(super::envelope_refusal());
        }
        // An epoch names the row's own stream, so there is no attribution key to rename.
        let epochs: Vec<_> = bundle.rows.iter().map(|row| row.0.epoch.as_str()).collect();
        if !super::screen_envelope(&epochs, &policy) {
            return Ok(invalid_bundle());
        }
        let hashed: Vec<_> = bundle
            .rows
            .iter()
            .map(|Object(row)| (row.attempt_sha256(), sha256(row)))
            .collect();
        let rows: Vec<_> = bundle
            .rows
            .iter()
            .zip(&hashed)
            .map(
                |(Object(row), (attempt_sha256, (content_sha256, json)))| AhubExecution {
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
                cursor: bundle.advance(),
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
            Some(AhubConflict::Cursor) => refusal(StatusCode::CONFLICT, "cursor_conflict"),
            Some(AhubConflict::Row) => refusal(StatusCode::CONFLICT, "entry_conflict"),
            None => unavailable(),
        },
        Err(_) => unavailable(),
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
    query: Result<Query<ExecutionCursorQuery>, QueryRejection>,
) -> Response {
    if let Err(refusal) = require_opt_in(&state).await {
        return *refusal;
    }
    let query = match query {
        Ok(Query(query))
            if valid_id(&query.machine_id) && valid_execution_project(&query.project_id) =>
        {
            query
        }
        _ => return refusal(StatusCode::BAD_REQUEST, "invalid_cursor_scope"),
    };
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
        _ => unavailable(),
    }
}

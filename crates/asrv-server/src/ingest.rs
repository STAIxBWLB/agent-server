pub mod capture;
mod legacy_float;

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use asrv_index::{
    DropCounts, IndexError, ScreenItem, ScreenOutcome, ScreenPolicy, screen_identifier, screen_item,
};
use asrv_storage::{
    AmemNote, IndexItem, IngestRevisionConflict, ItemKey, ItemScope, PrivacyTier, VmemIngest,
};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{auth::Authenticated, http::AppState, unix_seconds};

#[path = "ingest/adec.rs"]
mod adec;
#[path = "ingest/ares.rs"]
mod ares;
#[path = "ingest/arev.rs"]
mod arev;
pub use adec::{
    ADEC_EXPORT_SCHEMA, AdecBundle, AdecCursor, AdecCursorState, AdecDecisionRow, AdecOutcomeRow,
    AdecRouteRow, AdecRow, adec_row_valid, adec_source, screen_adec,
};
pub(crate) use adec::{adec_cursor, ingest_adec};
#[path = "ingest/ahub.rs"]
mod ahub;
pub use ahub::{
    AHUB_EXPORT_SCHEMA, AhubBundle, AhubCursor, AhubCursorState, AhubRow, AhubUsage,
    ahub_row_valid, ahub_source, screen_ahub,
};
pub(crate) use ahub::{ahub_cursor, ingest_ahub};
#[path = "ingest/ahub_execution.rs"]
mod ahub_execution;
pub(crate) use ahub_execution::{ahub_execution_cursor, ingest_ahub_execution};
pub use ares::{
    ARES_STREAM_SCHEMA, AresAttemptRow, AresBundle, AresClaimRow, AresCounts, AresCursor,
    AresCursorState, AresEdgeRow, AresReferenceRow, AresStreamRow, AresStudyRow,
    StudyTakeoverRequest, screen_ares, valid_ares_source,
};
pub(crate) use ares::{ares_cursor, ingest_ares, take_over_study};
pub use arev::{
    AREV_EXPORT_SCHEMA, ArevBundle, ArevCursor, ArevCursorState, ArevFinding, ArevRecordRow,
    ArevResolveRow, ArevReviewer, ArevRow, arev_edges, arev_source, screen_arev,
};
pub(crate) use arev::{arev_cursor, ingest_arev};

pub const MAX_INGEST_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_INGEST_ITEMS: usize = 500;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum WirePrivacy {
    Standard,
    Private,
    Pii,
}

impl From<WirePrivacy> for PrivacyTier {
    fn from(value: WirePrivacy) -> Self {
        match value {
            WirePrivacy::Standard => Self::Standard,
            WirePrivacy::Private => Self::Private,
            WirePrivacy::Pii => Self::Pii,
        }
    }
}

/// The authored row uses the agent-mem v0.46.0 NoteEntry shape.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AmemBundle {
    pub machine_id: String,
    pub project_id: String,
    pub session_id: String,
    pub items: Vec<AmemSnapshot>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AmemSnapshot {
    pub entry_id: String,
    pub content_sha256: String,
    pub entry: Value,
    pub privacy_tier: WirePrivacy,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VmemBundle {
    pub machine_id: String,
    pub vault_id: String,
    pub stream_revision: u64,
    #[serde(default)]
    pub full_manifest: bool,
    #[serde(default)]
    pub manifest_stems: Option<Vec<String>>,
    pub items: Vec<VmemSnapshot>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VmemSnapshot {
    pub stem: String,
    #[serde(alias = "sha256")]
    pub content_sha256: String,
    pub body: String,
    #[serde(default)]
    pub updated: Option<String>,
    #[serde(default)]
    pub frontmatter: Option<Value>,
    pub privacy_tier: WirePrivacy,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IngestCounts {
    pub uploaded: usize,
    pub deduped: usize,
    pub dropped_secret: usize,
    pub dropped_deny_path: usize,
    pub dropped_pii: usize,
    pub queued_embeddings: usize,
    #[serde(default, skip_serializing_if = "zero_count")]
    pub blocked_purged: usize,
}

fn zero_count(count: &usize) -> bool {
    *count == 0
}

impl IngestCounts {
    pub fn add_drop(&mut self, counts: DropCounts) {
        self.dropped_secret += counts.secret;
        self.dropped_deny_path += counts.deny_path;
        self.dropped_pii += counts.pii;
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CursorQuery {
    machine_id: String,
    vault_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CursorPosition {
    pub stream: String,
    pub scope_id: String,
    pub revision: u64,
}

#[derive(Deserialize, Serialize)]
pub struct CursorState {
    pub cursors: Vec<CursorPosition>,
    pub hashes: BTreeMap<String, String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScreeningConfig {
    #[serde(default)]
    deny_paths: Vec<String>,
    #[serde(default)]
    pii_patterns: Vec<String>,
}

pub fn load_screen_policy(path: &std::path::Path) -> Result<ScreenPolicy, &'static str> {
    let config: ScreeningConfig = match std::fs::read(path) {
        Ok(bytes) => {
            serde_json::from_slice(&bytes).map_err(|_| "invalid screening configuration")?
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => ScreeningConfig::default(),
        Err(_) => return Err("screening configuration could not be read"),
    };
    let deny: Vec<_> = config.deny_paths.iter().map(String::as_str).collect();
    let pii: Vec<_> = config.pii_patterns.iter().map(String::as_str).collect();
    ScreenPolicy::new(&deny, &pii).map_err(|_| "invalid screening literals")
}

pub fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte))
}

pub fn valid_project_id(value: &str) -> bool {
    !value.trim().is_empty()
        && value.encode_utf16().count() <= 400
        && !value.chars().any(char::is_control)
}

fn valid_sha(hash: &str) -> bool {
    hash.len() == 64 && is_lower_hex(hash)
}

fn is_lower_hex(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn screen_snapshot(snapshot: &VmemSnapshot, policy: &ScreenPolicy) -> Result<(), DropCounts> {
    let path = format!("notes/{}.md", snapshot.stem);
    let mut fields = vec![snapshot.body.as_str()];
    if let Some(updated) = &snapshot.updated {
        fields.push(updated);
    }
    if let Some(frontmatter) = &snapshot.frontmatter {
        let mut remaining = vec![frontmatter];
        while let Some(value) = remaining.pop() {
            match value {
                Value::String(text) => fields.push(text),
                Value::Array(entries) => remaining.extend(entries),
                Value::Object(entries) => {
                    fields.extend(entries.keys().map(String::as_str));
                    remaining.extend(entries.values());
                }
                _ => {}
            }
        }
    }
    match screen_item(
        ScreenItem {
            text: &fields,
            paths: &[&path],
        },
        policy,
    ) {
        ScreenOutcome::Accepted(_) => Ok(()),
        ScreenOutcome::Dropped(counts) => Err(counts),
    }
}

/// Screen the identifiers carried by an ingest envelope.
pub fn screen_envelope(values: &[&str], policy: &ScreenPolicy) -> bool {
    values.iter().all(|value| screen_identifier(value, policy))
}

pub const ENVELOPE_SCREENED: &str = "ingest_envelope_screened";
pub const ENVELOPE_CAUSE: &str = "envelope attribution matched the screening policy";
pub const ENVELOPE_NEXT: &str = "Rename the attribution key or adjust the screening policy if a configured literal matched. Retry with a key free of secrets and personal data.";

fn envelope_refusal() -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error": ENVELOPE_SCREENED, "cause": ENVELOPE_CAUSE, "next": ENVELOPE_NEXT})),
    )
        .into_response()
}

fn error(status: StatusCode, code: &'static str) -> Response {
    (status, Json(json!({"error":code}))).into_response()
}

fn machine_forbidden() -> Response {
    (
        StatusCode::FORBIDDEN,
        Json(json!({
            "error":"machine_forbidden",
            "cause":"the ingest machine ID differs from the bearer key's bound machine",
            "next":"Use a key for the attributed machine or an owner bearer key.",
        })),
    )
        .into_response()
}

pub(crate) async fn ingest_amem(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AmemBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_amem_bundle"),
    };
    if !identity.can_write_machine(&bundle.machine_id)
        || bundle.items.iter().any(|item| {
            item.entry["machine"]
                .as_str()
                .is_some_and(|machine| !identity.can_write_machine(machine))
        })
    {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let response = tokio::task::spawn_blocking(move || {
        let mut counts = IngestCounts::default();
        let accepted = match prepare_amem(&bundle, &policy, &mut counts) {
            Ok(accepted) => accepted,
            Err(code) => return Ok(Err(code)),
        };
        let items: Vec<_> = accepted
            .iter()
            .map(|(key, body, item)| IndexItem {
                key,
                machine_id: &bundle.machine_id,
                session_id: Some(&bundle.session_id),
                content_sha256: &item.content_sha256,
                body,
                privacy_tier: item.privacy_tier.into(),
            })
            .collect();
        let notes: Vec<_> = accepted
            .iter()
            .map(|(_, _, item)| AmemNote {
                authored_at: item.entry["at"].as_str().expect("validated authored time"),
                kind: item.entry["kind"].as_str(),
                task: item.entry["task"].as_str(),
            })
            .collect();
        let report = state
            .storage
            .ingest_amem_notes(&items, &notes, unix_seconds()?)?;
        counts.uploaded = report.uploaded;
        counts.deduped = report.deduped;
        counts.queued_embeddings = report.queued_embeddings;
        counts.blocked_purged = report.blocked_purged;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Ok(counts))
    })
    .await;
    match response {
        Ok(Ok(Ok(counts))) => Json(counts).into_response(),
        Ok(Ok(Err(code))) => error(StatusCode::BAD_REQUEST, code),
        Ok(Err(failure))
            if matches!(
                failure.downcast_ref::<IndexError>(),
                Some(IndexError::Conflict(_))
            ) =>
        {
            error(StatusCode::CONFLICT, "entry_conflict")
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

fn prepare_amem<'a>(
    bundle: &'a AmemBundle,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<Vec<(ItemKey, String, &'a AmemSnapshot)>, &'static str> {
    if !valid_id(&bundle.machine_id)
        || !valid_project_id(&bundle.project_id)
        || bundle.session_id.len() != 16
        || !is_lower_hex(&bundle.session_id)
    {
        return Err("amem_attribution_mismatch");
    }
    if bundle.items.len() > MAX_INGEST_ITEMS {
        return Err("invalid_amem_bundle");
    }
    let mut accepted = Vec::new();
    for item in &bundle.items {
        let body = amem_body(
            &bundle.machine_id,
            &bundle.project_id,
            &bundle.session_id,
            item,
        )?;
        match screen_amem(item, policy) {
            Ok(()) => accepted.push((
                ItemKey {
                    scope: ItemScope::Amem,
                    scope_id: bundle.project_id.clone(),
                    item_id: item.entry_id.clone(),
                },
                body,
                item,
            )),
            Err(dropped) => counts.add_drop(dropped),
        }
    }
    Ok(accepted)
}

pub fn amem_body(
    machine: &str,
    project: &str,
    session: &str,
    item: &AmemSnapshot,
) -> Result<String, &'static str> {
    let row = item.entry.as_object().ok_or("invalid_amem_entry")?;
    let string = |key: &str| row.get(key).and_then(Value::as_str);
    if string("schema") != Some("agent-hub.memory/v1")
        || string("op") != Some("note")
        || !matches!(string("scope"), Some("project" | "shared"))
        || !matches!(string("tier"), Some("short" | "long"))
        || !matches!(
            string("kind"),
            Some("decision" | "finding" | "contract" | "fail" | "preference")
        )
        || !string("at").is_some_and(|at| !at.is_empty() && at.len() <= 64)
        || !string("peer")
            .is_some_and(|peer| !peer.trim().is_empty() && peer.encode_utf16().count() <= 64)
        || !row
            .get("about")
            .and_then(Value::as_array)
            .is_some_and(|about| about.iter().all(Value::is_string))
        || row.iter().any(|(key, value)| match key.as_str() {
            "about" => false,
            "title" | "task" | "supersedes" | "promotedFrom" | "expires" => {
                !value.is_null() && !value.is_string()
            }
            "schema" | "op" | "id" | "at" | "machine" | "project" | "scope" | "tier" | "kind"
            | "peer" | "session" | "text" => !value.is_string(),
            "source" => {
                !value.is_null() && !matches!(value.as_str(), Some("hub" | "person" | "claude-mem"))
            }
            _ => true,
        })
    {
        return Err("invalid_amem_entry");
    }
    if !valid_id(machine)
        || !valid_project_id(project)
        || session.len() != 16
        || !is_lower_hex(session)
        || string("machine") != Some(machine)
        || string("project") != Some(project)
        || string("session") != Some(session)
    {
        return Err("amem_attribution_mismatch");
    }
    // NoteEntry identity is the SHA-256 of the sorted, compact payload without id.
    // Preserve absent vs null fields, which have distinct authored identities.
    let sha = amem_hash(row, false);
    if sha != item.content_sha256
        || sha[..32] != item.entry_id
        || string("id") != Some(&item.entry_id)
    {
        return Err("amem_hash_mismatch");
    }
    let text = string("text").ok_or("invalid_amem_entry")?;
    Ok(match string("title").filter(|title| !title.is_empty()) {
        Some(title) => format!("{title}\n{text}"),
        None => text.to_owned(),
    })
}

/// Hash a flat authored NoteEntry with the agent-mem canonical field ordering.
pub fn amem_hash(row: &serde_json::Map<String, Value>, include_id: bool) -> String {
    let payload: BTreeMap<_, _> = row
        .iter()
        .filter(|(key, _)| include_id || key.as_str() != "id")
        .collect();
    format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&payload).expect("JSON values serialize"))
    )
}

/// Screen an authored note after validating it with amem_body.
pub fn screen_amem(item: &AmemSnapshot, policy: &ScreenPolicy) -> Result<(), DropCounts> {
    let row = item.entry.as_object().expect("validated authored note");
    let mut fields: Vec<_> = row.values().filter_map(Value::as_str).collect();
    let about = row["about"].as_array().expect("validated about nodes");
    fields.extend(about.iter().filter_map(Value::as_str));
    let paths: Vec<_> = about
        .iter()
        .filter_map(Value::as_str)
        .filter_map(|node| {
            node.strip_prefix("path:").or_else(|| {
                node.strip_prefix("symbol:")
                    .and_then(|symbol| symbol.split_once('@').map(|(_, path)| path))
            })
        })
        .collect();
    match screen_item(
        ScreenItem {
            text: &fields,
            paths: &paths,
        },
        policy,
    ) {
        ScreenOutcome::Accepted(_) => Ok(()),
        ScreenOutcome::Dropped(counts) => Err(counts),
    }
}

pub(crate) async fn ingest_vmem(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<VmemBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_vmem_bundle"),
    };
    let Authenticated::Machine(machine) = identity else {
        return crate::vault::json_error(
            StatusCode::FORBIDDEN,
            "vault_machine_key_required",
            "A machine bearer key is required to push vmem.",
            "Create a key with asrv token rotate --machine-id and use it for asrv push.",
        );
    };
    if machine != bundle.machine_id {
        return machine_forbidden();
    }
    let mut stems = HashSet::new();
    if !valid_id(&bundle.machine_id)
        || !valid_id(&bundle.vault_id)
        || bundle.stream_revision == 0
        || bundle.items.len() > MAX_INGEST_ITEMS
        || (!bundle.full_manifest && bundle.manifest_stems.is_some())
        || bundle.items.iter().any(|item| {
            !asrv_storage::valid_vmem_stem(&item.stem)
                || !valid_sha(&item.content_sha256)
                || format!("{:x}", Sha256::digest(item.body.as_bytes())) != item.content_sha256
                || !stems.insert(&item.stem)
        })
        || bundle.manifest_stems.as_ref().is_some_and(|items| {
            items
                .iter()
                .any(|stem| !asrv_storage::valid_vmem_stem(stem))
        })
    {
        return error(StatusCode::BAD_REQUEST, "invalid_vmem_bundle");
    }
    let Ok(encoded) = serde_json::to_vec(&bundle) else {
        return error(StatusCode::BAD_REQUEST, "invalid_vmem_bundle");
    };
    let fingerprint = Sha256::digest(encoded).into();
    let storage = Arc::clone(&state.storage);
    // ponytail: a vmem manifest may remove notes, so wait for in-flight dispatch.
    // The write-preferring guard can also briefly park search and amem ingest.
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let response = tokio::task::spawn_blocking(move || {
        let mut counts = IngestCounts::default();
        let mut accepted = Vec::new();
        let mut remove = Vec::new();
        for item in &bundle.items {
            match screen_snapshot(item, &policy) {
                Ok(()) => accepted.push((
                    ItemKey {
                        scope: ItemScope::Vmem,
                        scope_id: bundle.vault_id.clone(),
                        item_id: item.stem.clone(),
                    },
                    item,
                )),
                Err(dropped) => {
                    counts.add_drop(dropped);
                    remove.push(item.stem.clone());
                }
            }
        }
        let manifest = bundle.full_manifest.then(|| {
            bundle
                .manifest_stems
                .unwrap_or_else(|| bundle.items.iter().map(|item| item.stem.clone()).collect())
        });
        let items: Vec<_> = accepted
            .iter()
            .map(|(key, item)| IndexItem {
                key,
                machine_id: &bundle.machine_id,
                session_id: None,
                content_sha256: &item.content_sha256,
                body: &item.body,
                privacy_tier: item.privacy_tier.into(),
            })
            .collect();
        let report = storage.ingest_vmem(
            VmemIngest {
                machine_id: &bundle.machine_id,
                vault_id: &bundle.vault_id,
                revision: bundle.stream_revision,
                fingerprint,
                items: &items,
                manifest: manifest.as_deref(),
                remove: &remove,
            },
            unix_seconds()?,
        )?;
        counts.uploaded = report.uploaded;
        counts.deduped = report.deduped;
        counts.queued_embeddings = report.queued_embeddings;
        counts.blocked_purged = report.blocked_purged;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(counts)
    })
    .await;
    match response {
        Ok(Ok(counts)) => Json(counts).into_response(),
        Ok(Err(failure)) if failure.is::<asrv_storage::VaultOwnershipError>() => {
            crate::vault::ownership_error(
                *failure
                    .downcast_ref::<asrv_storage::VaultOwnershipError>()
                    .expect("checked ownership error"),
            )
        }
        Ok(Err(failure)) if failure.is::<IngestRevisionConflict>() => {
            error(StatusCode::CONFLICT, "revision_conflict")
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn cursors(
    State(state): State<Arc<AppState>>,
    Query(query): Query<CursorQuery>,
) -> Response {
    if !valid_id(&query.machine_id) || query.vault_id.as_deref().is_some_and(|id| !valid_id(id)) {
        return error(StatusCode::BAD_REQUEST, "invalid_cursor_scope");
    }
    let response = tokio::task::spawn_blocking(move || {
        let cursors = state
            .storage
            .ingest_cursors(&query.machine_id)?
            .into_iter()
            .map(|cursor| CursorPosition {
                stream: cursor.stream,
                scope_id: cursor.scope_id,
                revision: cursor.revision,
            })
            .collect();
        let hashes = match query.vault_id {
            Some(vault_id) => state.storage.vmem_hashes(&vault_id)?.into_iter().collect(),
            None => BTreeMap::new(),
        };
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(CursorState { cursors, hashes })
    })
    .await;
    match response {
        Ok(Ok(cursors)) => Json(cursors).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

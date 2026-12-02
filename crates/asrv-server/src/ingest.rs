use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use asrv_index::{DropCounts, ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{
    IndexItem, IngestRevisionConflict, ItemKey, ItemScope, PrivacyTier, VmemIngest,
};
use axum::{
    Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::{http::AppState, unix_seconds};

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

fn valid_stem(stem: &str) -> bool {
    !stem.is_empty()
        && stem.len() <= 1024
        && !stem.starts_with('.')
        && !stem.contains(['/', '\\'])
        && !stem.chars().any(char::is_control)
}

fn valid_sha(hash: &str) -> bool {
    hash.len() == 64
        && hash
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

fn error(status: StatusCode, code: &'static str) -> Response {
    (status, Json(json!({"error":code}))).into_response()
}

pub(crate) async fn ingest_vmem(
    State(state): State<Arc<AppState>>,
    input: Result<Json<VmemBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_vmem_bundle"),
    };
    let mut stems = HashSet::new();
    if !valid_id(&bundle.machine_id)
        || !valid_id(&bundle.vault_id)
        || bundle.stream_revision == 0
        || bundle.items.len() > MAX_INGEST_ITEMS
        || (!bundle.full_manifest && bundle.manifest_stems.is_some())
        || bundle.items.iter().any(|item| {
            !valid_stem(&item.stem)
                || !valid_sha(&item.content_sha256)
                || format!("{:x}", Sha256::digest(item.body.as_bytes())) != item.content_sha256
                || !stems.insert(&item.stem)
        })
        || bundle
            .manifest_stems
            .as_ref()
            .is_some_and(|items| items.iter().any(|stem| !valid_stem(stem)))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_vmem_bundle");
    }
    let Ok(encoded) = serde_json::to_vec(&bundle) else {
        return error(StatusCode::BAD_REQUEST, "invalid_vmem_bundle");
    };
    let fingerprint = Sha256::digest(encoded).into();
    let storage = Arc::clone(&state.storage);
    let response = tokio::task::spawn_blocking(move || {
        let mut counts = IngestCounts::default();
        let mut accepted = Vec::new();
        let mut remove = Vec::new();
        for item in &bundle.items {
            match screen_snapshot(item, &state.screen_policy) {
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
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(counts)
    })
    .await;
    match response {
        Ok(Ok(counts)) => Json(counts).into_response(),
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

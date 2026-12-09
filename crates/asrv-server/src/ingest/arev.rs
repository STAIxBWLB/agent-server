//! `POST /v1/ingest/arev`: text-free review ledger rows from `arev export --to jsonl`
//! (agent-review.ledger-export/v1, agent-review v0.20.1).
//!
//! Rows are typed with unknown fields denied, so an export made with `--with-text`
//! (finding `text`, resolve `rationale`) is refused instead of stored. Lineage edges are
//! written only from attested fields of the same row, all in the stamped project scope.

use std::sync::Arc;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{
    ArevConflict, ArevCursorAdvance, ArevIngest, ArevResolution, ArevReview, LineageEdge,
    LineageNode, LineageScope, ScopeKind,
};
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

pub const AREV_EXPORT_SCHEMA: &str = "agent-review.ledger-export/v1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArevBundle {
    pub machine_id: String,
    pub project_id: String,
    pub rows: Vec<ArevRow>,
    /// Present only when the export trailer was complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<ArevCursor>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArevCursor {
    pub expected: Option<String>,
    pub next: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum ArevRow {
    Record(ArevRecordRow),
    Resolve(ArevResolveRow),
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArevRecordRow {
    pub schema: String,
    pub project_id: String,
    pub record_id: String,
    pub packet_id: String,
    pub pr: Option<u64>,
    pub head_sha: String,
    pub base_sha: Option<String>,
    pub merge_base_sha: Option<String>,
    pub verdict: String,
    pub at: String,
    pub reviewer: ArevReviewer,
    pub findings: Vec<ArevFinding>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArevReviewer {
    pub id: String,
    pub model_family: String,
    pub model: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArevFinding {
    pub id: String,
    pub pass: String,
    pub severity: String,
    pub disposition: String,
    pub origin: String,
    pub path: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ArevResolveRow {
    pub schema: String,
    pub project_id: String,
    pub finding: String,
    pub disposition: String,
    pub head: String,
    pub pr: Option<u64>,
    pub at: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ArevCursorQuery {
    machine_id: String,
    project_id: String,
}

#[derive(Serialize, Deserialize)]
pub struct ArevCursorState {
    pub cursor: Option<String>,
}

pub fn arev_source(project_id: &str) -> String {
    format!("arev:{project_id}")
}

fn content_hash<T: Serialize>(row: &T) -> (String, String) {
    let json = serde_json::to_string(row).expect("typed rows serialize");
    (format!("{:x}", Sha256::digest(json.as_bytes())), json)
}

pub fn screen_arev(row: &ArevRow, policy: &ScreenPolicy) -> Result<(), asrv_index::DropCounts> {
    let mut text: Vec<&str> = Vec::new();
    let mut paths: Vec<&str> = Vec::new();
    match row {
        ArevRow::Record(r) => {
            text.extend([
                r.record_id.as_str(),
                &r.packet_id,
                &r.head_sha,
                &r.verdict,
                &r.at,
                &r.reviewer.id,
                &r.reviewer.model_family,
            ]);
            text.extend(r.base_sha.as_deref());
            text.extend(r.merge_base_sha.as_deref());
            text.extend(r.reviewer.model.as_deref());
            for finding in &r.findings {
                text.extend([
                    finding.id.as_str(),
                    &finding.pass,
                    &finding.severity,
                    &finding.disposition,
                    &finding.origin,
                ]);
                paths.extend(finding.path.as_deref());
            }
        }
        ArevRow::Resolve(r) => {
            text.extend([r.finding.as_str(), &r.disposition, &r.head, &r.at]);
        }
    }
    match screen_item(
        ScreenItem {
            text: &text,
            paths: &paths,
        },
        policy,
    ) {
        ScreenOutcome::Accepted(_) => Ok(()),
        ScreenOutcome::Dropped(counts) => Err(counts),
    }
}

fn row_valid(row: &ArevRow, project: &str) -> bool {
    let (schema, row_project) = match row {
        ArevRow::Record(r) => (&r.schema, &r.project_id),
        ArevRow::Resolve(r) => (&r.schema, &r.project_id),
    };
    schema == AREV_EXPORT_SCHEMA && row_project == project
}

/// Attested edges of one record: the review to its head commit and, when the record
/// names one, to its pull request. Both endpoints use the stamped project scope.
pub fn arev_edges(project_id: &str, row: &ArevRecordRow) -> Vec<LineageEdge> {
    let scope = LineageScope {
        kind: ScopeKind::Project,
        id: project_id.into(),
    };
    let node = |reference: String| LineageNode {
        reference,
        scope: scope.clone(),
    };
    let review = node(format!("review:{}", row.packet_id));
    let mut targets = vec![node(format!("commit:{}", row.head_sha))];
    if let Some(pr) = row.pr {
        targets.push(node(format!("{project_id}#{pr}")));
    }
    targets
        .into_iter()
        .map(|to| LineageEdge {
            from: review.clone(),
            to,
        })
        .filter(|edge| edge.from.valid() && edge.to.valid())
        .collect()
}

pub(crate) async fn ingest_arev(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<ArevBundle>, JsonRejection>,
) -> Response {
    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_arev_bundle"),
    };
    if !valid_id(&bundle.machine_id)
        || !valid_project_id(&bundle.project_id)
        || bundle.rows.len() > MAX_INGEST_ITEMS
        || !bundle
            .rows
            .iter()
            .all(|row| row_valid(row, &bundle.project_id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_arev_bundle");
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
        let accepted: Vec<&ArevRow> = bundle
            .rows
            .iter()
            .filter(|row| match screen_arev(row, &policy) {
                Ok(()) => true,
                Err(dropped) => {
                    counts.add_drop(dropped);
                    false
                }
            })
            .collect();
        let mut hashed = Vec::new();
        for row in &accepted {
            hashed.push(match row {
                ArevRow::Record(r) => content_hash(r),
                ArevRow::Resolve(r) => content_hash(r),
            });
        }
        let mut reviews = Vec::new();
        let mut resolutions = Vec::new();
        let mut edges = Vec::new();
        for (row, (sha, json)) in accepted.iter().zip(&hashed) {
            match row {
                ArevRow::Record(r) => {
                    reviews.push(ArevReview {
                        packet_id: &r.packet_id,
                        head_sha: &r.head_sha,
                        record_id: &r.record_id,
                        pr: r.pr,
                        verdict: &r.verdict,
                        at: &r.at,
                        content_sha256: sha,
                        row: json,
                    });
                    edges.extend(arev_edges(&bundle.project_id, r));
                }
                ArevRow::Resolve(r) => resolutions.push(ArevResolution {
                    finding_id: &r.finding,
                    head_sha: &r.head,
                    at: &r.at,
                    disposition: &r.disposition,
                    pr: r.pr,
                    content_sha256: sha,
                    row: json,
                }),
            }
        }
        // Edges first: if storage fails later the cursor has not moved, so a retry
        // re-sends these rows and rewrites the same idempotent edges.
        for edge in &edges {
            state.storage.upsert_lineage_edge(edge)?;
        }
        let source = arev_source(&bundle.project_id);
        let report = state.storage.ingest_arev(
            &ArevIngest {
                machine_id: &bundle.machine_id,
                project_id: &bundle.project_id,
                source: &source,
                reviews: &reviews,
                resolutions: &resolutions,
                cursor: bundle.cursor.as_ref().map(|cursor| ArevCursorAdvance {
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
        Ok(Err(failure)) => match failure.downcast_ref::<ArevConflict>() {
            Some(ArevConflict::Cursor) => error(StatusCode::CONFLICT, "cursor_conflict"),
            Some(ArevConflict::Row) => error(StatusCode::CONFLICT, "entry_conflict"),
            None if failure.downcast_ref::<asrv_index::IndexError>().is_some() => {
                error(StatusCode::BAD_REQUEST, "invalid_arev_bundle")
            }
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn arev_cursor(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Query(query): Query<ArevCursorQuery>,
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
            .arev_cursor(&query.machine_id, &arev_source(&query.project_id))
    })
    .await;
    match response {
        Ok(Ok(cursor)) => Json(ArevCursorState { cursor }).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

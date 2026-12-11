use std::collections::BTreeSet;

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, contains_pii, screen_item};
use asrv_storage::{MAX_CAPTURE_BYTES, MAX_CAPTURE_ROWS, ProposalPrivacyTier};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{amem_hash, is_lower_hex, valid_id, valid_project_id};

pub const MAX_CAPTURE_EXPORT_BYTES: usize = MAX_CAPTURE_BYTES + 1024;

const SCHEMA: &str = "agent-mem.capture-read-only-export/v1";

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CaptureExport {
    pub project: String,
    pub session: String,
    pub machine_id: String,
    pub rows: Vec<Value>,
}

pub struct PreparedCapture {
    pub session: asrv_storage::CaptureSession,
    pub withheld: usize,
}

fn valid_hex(value: &str, length: usize) -> bool {
    value.len() == length && is_lower_hex(value)
}

pub fn valid_request(project: &str, session: &str) -> bool {
    valid_project_id(project) && !project.starts_with('-') && valid_hex(session, 16)
}

pub fn parse_export(
    bytes: &[u8],
    project: &str,
    session: &str,
) -> Result<(Option<CaptureExport>, usize), &'static str> {
    if bytes.len() > MAX_CAPTURE_EXPORT_BYTES || !valid_request(project, session) {
        return Err("capture_export_invalid");
    }
    let mut lines = std::str::from_utf8(bytes)
        .map_err(|_| "capture_export_invalid")?
        .lines();
    let trailer: Value =
        serde_json::from_str(lines.next_back().ok_or("capture_export_incomplete")?)
            .map_err(|_| "capture_export_incomplete")?;
    let count = trailer["exported"]
        .as_u64()
        .ok_or("capture_export_incomplete")?;
    let withheld = trailer["withheld"]
        .as_u64()
        .and_then(|count| usize::try_from(count).ok())
        .ok_or("capture_export_incomplete")?;
    if trailer["schema"] != SCHEMA
        || trailer["type"] != "trailer"
        || trailer["incomplete"] != false
        || count > MAX_CAPTURE_ROWS as u64
    {
        return Err("capture_export_incomplete");
    }
    let rows = lines
        .take(MAX_CAPTURE_ROWS + 1)
        .map(serde_json::from_str)
        .collect::<Result<Vec<Value>, _>>()
        .map_err(|_| "capture_export_invalid")?;
    if rows.len() as u64 != count {
        return Err("capture_export_incomplete");
    }
    let Some(first) = rows.first() else {
        return Ok((None, withheld));
    };
    let machine = first["machineId"]
        .as_str()
        .filter(|id| valid_id(id))
        .ok_or("capture_export_invalid")?;
    Ok((
        Some(CaptureExport {
            project: project.into(),
            session: session.into(),
            machine_id: machine.into(),
            rows,
        }),
        withheld,
    ))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Authored<'a> {
    project: &'a str,
    machine_id: &'a str,
    session: &'a str,
    at: &'a str,
    agent: &'a str,
    event: &'a str,
    tool: Option<&'a str>,
    paths: Vec<&'a str>,
    status: Option<&'a str>,
    excerpt: &'a str,
    #[serde(default)]
    subagent: bool,
    privacy_tier: ProposalPrivacyTier,
}

pub const CAPTURE_PII_LOCAL_ONLY: &str = "capture_pii_local_only";

pub fn prepare(
    export: &CaptureExport,
    policy: &ScreenPolicy,
    upstream_only: bool,
) -> Result<PreparedCapture, &'static str> {
    if !valid_request(&export.project, &export.session)
        || !valid_id(&export.machine_id)
        || export.rows.len() > MAX_CAPTURE_ROWS
    {
        return Err("capture_attribution_mismatch");
    }
    if !super::screen_envelope(
        &[&export.project, &export.machine_id, &export.session],
        policy,
    ) {
        return Err(super::ENVELOPE_SCREENED);
    }
    let mut rows = Vec::new();
    let mut withheld = 0;
    let mut ids = BTreeSet::new();
    let mut agent = None;
    for raw in &export.rows {
        let mut fields = raw.as_object().ok_or("capture_row_invalid")?.clone();
        let schema = fields.remove("schema");
        let record_type = fields.remove("type");
        let row_id = fields.remove("rowId");
        let sha = fields.remove("contentHash");
        let id = row_id
            .as_ref()
            .and_then(Value::as_str)
            .filter(|id| valid_hex(id, 64))
            .ok_or("capture_row_invalid")?;
        let sha = sha
            .as_ref()
            .and_then(Value::as_str)
            .ok_or("capture_row_invalid")?;
        if schema.as_ref().and_then(Value::as_str) != Some(SCHEMA)
            || record_type.as_ref().and_then(Value::as_str) != Some("capture")
            || !fields.contains_key("tool")
            || !fields.contains_key("status")
            || fields.get("subagent").is_some_and(|value| value != true)
            || sha != amem_hash(&fields, true)
            || !ids.insert(id.to_owned())
        {
            return Err("capture_row_invalid");
        }
        let body = Value::Object(fields);
        let row = Authored::deserialize(&body).map_err(|_| "capture_row_invalid")?;
        if row.project != export.project
            || row.machine_id != export.machine_id
            || row.session != export.session
            || row.agent.is_empty()
            || row.event.is_empty()
            || agent.is_some_and(|agent| agent != row.agent)
            || time::OffsetDateTime::parse(row.at, &time::format_description::well_known::Rfc3339)
                .is_err()
            || row.privacy_tier == ProposalPrivacyTier::Public
        {
            return Err("capture_attribution_mismatch");
        }
        if upstream_only && row.privacy_tier == ProposalPrivacyTier::Pii {
            return Err(CAPTURE_PII_LOCAL_ONLY);
        }
        agent = Some(raw["agent"].as_str().expect("validated agent"));
        let fields = [
            Some(row.at),
            Some(row.agent),
            Some(row.event),
            row.tool,
            row.status,
            Some(row.excerpt),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        let item = ScreenItem {
            text: &fields,
            paths: &row.paths,
        };
        if upstream_only && contains_pii(&item, policy) {
            return Err(CAPTURE_PII_LOCAL_ONLY);
        }
        if matches!(screen_item(item, policy), ScreenOutcome::Dropped(_)) {
            withheld += 1;
            continue;
        }
        let text = serde_json::json!({
            "at": row.at, "agent": row.agent, "event": row.event,
            "subagent": row.subagent, "tool": row.tool, "status": row.status, "excerpt": row.excerpt,
        }).to_string();
        rows.push(asrv_storage::CaptureRow {
            id: id.into(),
            sha256: sha.into(),
            privacy_tier: row.privacy_tier,
            text,
            paths: row.paths.into_iter().map(str::to_owned).collect(),
        });
    }
    Ok(PreparedCapture {
        session: asrv_storage::CaptureSession {
            machine_id: export.machine_id.clone(),
            project: export.project.clone(),
            session: export.session.clone(),
            rows,
        },
        withheld,
    })
}

// The blocking closure returns a ready HTTP response as its error, as the sibling handlers do.
#[allow(clippy::result_large_err)]
pub(crate) async fn ingest(
    axum::extract::State(state): axum::extract::State<std::sync::Arc<crate::http::AppState>>,
    axum::Extension(identity): axum::Extension<crate::auth::Authenticated>,
    input: Result<axum::Json<CaptureExport>, axum::extract::rejection::JsonRejection>,
) -> axum::response::Response {
    use super::{error, machine_forbidden};
    use axum::{Json, http::StatusCode, response::IntoResponse};

    let Json(bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_capture_bundle"),
    };
    if !identity.can_write_machine(&bundle.machine_id) {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let receipt = tokio::task::spawn_blocking(move || {
        let input = prepare(&bundle, &policy, false).map_err(|code| {
            if code == super::ENVELOPE_SCREENED {
                super::envelope_refusal()
            } else {
                error(StatusCode::BAD_REQUEST, code)
            }
        })?;
        let now = crate::unix_seconds()
            .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"))?;
        let stored = state
            .storage
            .ingest_capture(&input.session, now)
            .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"))?;
        let rows = input.session.rows.len();
        Ok(Json(serde_json::json!({
            "uploaded": if stored { rows } else { 0 },
            "deduped": if stored { 0 } else { rows },
            "withheld": input.withheld,
        }))
        .into_response())
    })
    .await;
    match receipt {
        Ok(Ok(response) | Err(response)) => response,
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

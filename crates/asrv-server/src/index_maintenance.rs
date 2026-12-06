use std::{collections::HashSet, path::Path, sync::Arc};

use asrv_storage::{
    AmemReconcile, AmemReconcileScope, IndexDelete, ProposalTarget, ReconcileConflict,
};
use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::de::DeserializeOwned;
use serde_json::json;

use crate::{
    auth::Authenticated,
    http::AppState,
    ingest::{MAX_INGEST_BYTES, load_screen_policy, valid_id, valid_project_id},
};

fn error(status: StatusCode, code: &'static str) -> Response {
    (status, Json(json!({"error":code}))).into_response()
}

fn decode<T: DeserializeOwned>(
    input: Result<Json<T>, JsonRejection>,
) -> Result<T, (StatusCode, Json<serde_json::Value>)> {
    input.map(|Json(value)| value).map_err(|rejection| {
        let status = if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
            StatusCode::PAYLOAD_TOO_LARGE
        } else {
            StatusCode::BAD_REQUEST
        };
        (
            status,
            Json(json!({"error":"invalid_index_maintenance_request"})),
        )
    })
}

fn valid_entry_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn valid_amem_scope(machine: &str, project: &str) -> bool {
    valid_id(machine) && valid_project_id(project)
}

pub(crate) async fn delete_indexed(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<IndexDelete>, JsonRejection>,
) -> Response {
    let request = match decode(input) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };
    let machine = match (&identity, request.target) {
        (Authenticated::Owner, _) => None,
        (Authenticated::Machine(machine), ProposalTarget::Vmem) => Some(machine.clone()),
        (Authenticated::Access, _) => {
            return crate::vault::json_error(
                StatusCode::FORBIDDEN,
                "owner_required",
                "An Access assertion alone does not authorize index deletion.",
                "Supply an owner bearer credential, or use the owning machine key for vault deletion.",
            );
        }
        _ => return error(StatusCode::FORBIDDEN, "owner_required"),
    };
    if !request.target.valid_scope(&request.scope)
        || request
            .item_id
            .as_deref()
            .is_some_and(|id| match request.target {
                ProposalTarget::Vmem => !asrv_storage::valid_vmem_stem(id),
                ProposalTarget::Amem => !valid_entry_id(id),
            })
    {
        return error(StatusCode::BAD_REQUEST, "invalid_index_scope");
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    match tokio::task::spawn_blocking(move || {
        let _dispatch_guard = policy;
        match machine {
            Some(machine) => state.storage.delete_vault_as_machine(&request, &machine),
            None => state.storage.delete_indexed(&request),
        }
    })
    .await
    {
        Ok(Ok(removed)) => Json(json!({"removed":removed})).into_response(),
        Ok(Err(failure)) if failure.is::<asrv_storage::VaultOwnershipError>() => {
            crate::vault::ownership_error(
                *failure
                    .downcast_ref::<asrv_storage::VaultOwnershipError>()
                    .expect("checked ownership error"),
            )
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn rescreen(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
) -> Response {
    if identity != Authenticated::Owner {
        return error(StatusCode::FORBIDDEN, "owner_required");
    }
    let Ok(mut current_policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let result = tokio::task::spawn_blocking(move || {
        let policy = load_policy(&state.data_dir)?;
        let report = state
            .storage
            .rescreen_indexed(&policy)
            .map_err(|_| "storage_unavailable")?;
        *current_policy = policy;
        Ok::<_, &'static str>(report)
    })
    .await;
    match result {
        Ok(Ok(report)) => Json(json!({
            "removed":report.removed,"droppedSecret":report.drops.secret,
            "droppedDenyPath":report.drops.deny_path,"droppedPii":report.drops.pii,
        }))
        .into_response(),
        Ok(Err("invalid_screen_policy")) => error(StatusCode::BAD_REQUEST, "invalid_screen_policy"),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

fn load_policy(data_dir: &Path) -> Result<asrv_index::ScreenPolicy, &'static str> {
    load_screen_policy(&data_dir.join("config.json")).map_err(|_| "invalid_screen_policy")
}

pub(crate) async fn begin(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AmemReconcileScope>, JsonRejection>,
) -> Response {
    let request = match decode(input) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };
    if !identity.can_reconcile(&request.machine_id) {
        return error(StatusCode::FORBIDDEN, "reconcile_machine_forbidden");
    }
    if !valid_amem_scope(&request.machine_id, &request.project_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_amem_scope");
    }
    match tokio::task::spawn_blocking(move || {
        state
            .storage
            .begin_amem_reconcile(&request.machine_id, &request.project_id)
    })
    .await
    {
        Ok(Ok(barrier)) => Json(json!({"barrier":barrier})).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

fn valid_manifest_ids(request: &AmemReconcile) -> bool {
    let count = request
        .entry_ids
        .len()
        .saturating_add(request.screened_entry_ids.len());
    if count > MAX_INGEST_BYTES / 32 {
        return false;
    }
    let mut ids = HashSet::with_capacity(count);
    request
        .entry_ids
        .iter()
        .chain(&request.screened_entry_ids)
        .all(|id| valid_entry_id(id) && ids.insert(id))
}

pub(crate) async fn reconcile(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AmemReconcile>, JsonRejection>,
) -> Response {
    let request = match decode(input) {
        Ok(request) => request,
        Err(error) => return error.into_response(),
    };
    if !identity.can_reconcile(&request.machine_id) {
        return error(StatusCode::FORBIDDEN, "reconcile_machine_forbidden");
    }
    if !valid_amem_scope(&request.machine_id, &request.project_id)
        || request.barrier < 1
        || !valid_manifest_ids(&request)
    {
        return error(StatusCode::BAD_REQUEST, "invalid_amem_manifest");
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    match tokio::task::spawn_blocking(move || {
        let _dispatch_guard = policy;
        state.storage.reconcile_amem(&request)
    })
    .await
    {
        Ok(Ok(removed)) => Json(json!({"removed":removed})).into_response(),
        Ok(Err(failure)) if failure.is::<ReconcileConflict>() => {
            error(StatusCode::CONFLICT, "amem_reconciliation_superseded")
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

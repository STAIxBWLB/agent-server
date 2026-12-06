use std::sync::Arc;

use asrv_storage::VaultOwnershipError;
use axum::{
    Extension, Json,
    extract::{State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{auth::Authenticated, http::AppState, ingest::valid_id};

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VaultTakeoverRequest {
    pub vault_id: String,
    pub machine_id: String,
}

pub(crate) fn ownership_error(error: VaultOwnershipError) -> Response {
    let status = match error {
        VaultOwnershipError::Quarantined => StatusCode::CONFLICT,
        VaultOwnershipError::WrongMachine => StatusCode::FORBIDDEN,
        VaultOwnershipError::Unclaimed => StatusCode::NOT_FOUND,
    };
    json_error(status, error.code(), error.cause(), error.next())
}

pub(crate) fn json_error(status: StatusCode, code: &str, cause: &str, next: &str) -> Response {
    (
        status,
        Json(json!({"error":code,"cause":cause,"nextStep":next})),
    )
        .into_response()
}

pub(crate) async fn takeover(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    request: Result<Json<VaultTakeoverRequest>, JsonRejection>,
) -> Response {
    if identity != Authenticated::Owner {
        return json_error(
            StatusCode::FORBIDDEN,
            "owner_required",
            "Vault takeover requires an owner bearer credential.",
            "Supply the owner bearer token to asrv vault takeover.",
        );
    }
    let Ok(Json(request)) = request else {
        return invalid_request();
    };
    if !valid_id(&request.vault_id) || !valid_id(&request.machine_id) {
        return invalid_request();
    }
    let Ok(guard) = state.write_screen_policy().await else {
        return json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "storage_unavailable",
            "Vault ownership could not be changed.",
            "Check server storage health and retry the takeover.",
        );
    };
    let result = tokio::task::spawn_blocking(move || {
        let _guard = guard;
        state.storage.take_over_vault(
            &request.vault_id,
            &request.machine_id,
            crate::unix_seconds()?,
        )
    })
    .await;
    match result {
        Ok(Ok(audit)) => Json(audit).into_response(),
        Ok(Err(error)) if error.is::<VaultOwnershipError>() => ownership_error(
            *error
                .downcast_ref::<VaultOwnershipError>()
                .expect("checked ownership error"),
        ),
        _ => json_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "storage_unavailable",
            "Vault ownership could not be changed.",
            "Check server storage health and retry the takeover.",
        ),
    }
}

fn invalid_request() -> Response {
    json_error(
        StatusCode::BAD_REQUEST,
        "invalid_vault_takeover",
        "A valid vault and machine ID are required.",
        "Supply --vault and --machine with letters, digits, dots, underscores or hyphens.",
    )
}

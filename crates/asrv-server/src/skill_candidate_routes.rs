use std::sync::Arc;

use asrv_storage::{SkillCandidateStatus, StorageBackend};
use axum::{
    Extension, Json,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;

use crate::{auth::Authenticated, http::AppState};

const PAGE_SIZE: u32 = 100;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DecisionInput {
    status: SkillCandidateStatus,
}

pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    Extension(auth): Extension<Authenticated>,
) -> Response {
    if auth != Authenticated::Owner {
        return error(StatusCode::FORBIDDEN, "owner_required");
    }
    match tokio::task::spawn_blocking(move || state.storage.list_skill_candidates(PAGE_SIZE)).await
    {
        Ok(Ok(items)) => Json(json!({"items": items})).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn decide(
    State(state): State<Arc<AppState>>,
    Extension(auth): Extension<Authenticated>,
    id: Result<Path<String>, PathRejection>,
    input: Result<Json<DecisionInput>, JsonRejection>,
) -> Response {
    if auth != Authenticated::Owner {
        return error(StatusCode::FORBIDDEN, "owner_required");
    }
    let Ok(Path(id)) = id else {
        return error(StatusCode::BAD_REQUEST, "invalid_skill_candidate");
    };
    if id.len() != 64
        || !id
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return error(StatusCode::BAD_REQUEST, "invalid_skill_candidate");
    }
    let Json(input) = match input {
        Ok(input) => input,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "skill_candidate_decision_too_large",
            );
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_skill_candidate_decision"),
    };
    if input.status == SkillCandidateStatus::Pending {
        return error(StatusCode::BAD_REQUEST, "invalid_skill_candidate_decision");
    }
    let Ok(now) = crate::unix_seconds() else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let storage: Arc<dyn StorageBackend> = Arc::clone(&state.storage);
    match tokio::task::spawn_blocking(move || {
        storage.decide_skill_candidate(&id, input.status, now)
    })
    .await
    {
        Ok(Ok(Some(candidate))) => Json(candidate).into_response(),
        Ok(Ok(None)) => error(StatusCode::NOT_FOUND, "skill_candidate_not_found"),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

fn error(status: StatusCode, code: &'static str) -> Response {
    (status, Json(json!({"error":code}))).into_response()
}

use std::sync::Arc;

use asrv_storage::{ProposalAck, ProposalError, ProposalQuery, ProposalTarget};
use axum::{
    Json,
    extract::{
        Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::json;

use crate::http::AppState;

pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    query: Result<Query<ProposalQuery>, QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return error(StatusCode::BAD_REQUEST, "invalid_proposal_query");
    };
    match tokio::task::spawn_blocking(move || state.storage.list_proposals(&query)).await {
        Ok(Ok(page)) => Json(page).into_response(),
        Ok(Err(failure)) if failure.downcast_ref() == Some(&ProposalError::Invalid) => {
            error(StatusCode::BAD_REQUEST, "invalid_proposal_query")
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProposalScope {
    target: ProposalTarget,
    scope: String,
}

#[derive(serde::Deserialize)]
#[serde(untagged)]
pub(crate) enum AckInput {
    Single(ProposalAck),
    Bulk(ProposalScope),
}

pub(crate) async fn ack(
    State(state): State<Arc<AppState>>,
    id: Result<Path<String>, PathRejection>,
    input: Result<Json<AckInput>, JsonRejection>,
) -> Response {
    let Ok(Path(id)) = id else {
        return error(StatusCode::BAD_REQUEST, "invalid_proposal_ack");
    };
    let Json(input) = match input {
        Ok(input) => input,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "proposal_ack_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_proposal_ack"),
    };
    if id == "stale-all" {
        let AckInput::Bulk(ProposalScope { target, scope }) = input else {
            return error(StatusCode::BAD_REQUEST, "invalid_proposal_ack");
        };
        return match tokio::task::spawn_blocking(move || {
            state.storage.ack_stale_proposals(target, &scope)
        })
        .await
        {
            Ok(Ok(count)) => Json(json!({"acknowledged": count})).into_response(),
            Ok(Err(failure)) if failure.downcast_ref() == Some(&ProposalError::Invalid) => {
                error(StatusCode::BAD_REQUEST, "invalid_proposal_ack")
            }
            _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        };
    }
    let (Ok(id), AckInput::Single(input)) = (id.parse(), input) else {
        return error(StatusCode::BAD_REQUEST, "invalid_proposal_ack");
    };
    match tokio::task::spawn_blocking(move || state.storage.ack_proposal(id, &input)).await {
        Ok(Ok(proposal)) => Json(proposal).into_response(),
        Ok(Err(failure)) => match failure.downcast_ref::<ProposalError>() {
            Some(ProposalError::Invalid) => error(StatusCode::BAD_REQUEST, "invalid_proposal_ack"),
            Some(ProposalError::NotFound) => error(StatusCode::NOT_FOUND, "proposal_not_found"),
            Some(ProposalError::Conflict) => error(StatusCode::CONFLICT, "proposal_state_conflict"),
            Some(ProposalError::Stale) => error(StatusCode::CONFLICT, "proposal_stale"),
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

fn error(status: StatusCode, code: &'static str) -> Response {
    (status, Json(json!({"error":code}))).into_response()
}

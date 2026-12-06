//! Operator routes: dead-letter jobs and the LLM usage ledger summary.

use std::sync::Arc;

use asrv_storage::JobRetry;
use axum::{
    Json,
    extract::{
        Path, Query, State,
        rejection::{PathRejection, QueryRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

use crate::http::AppState;

/// Largest page `GET /v1/jobs` returns.
pub(crate) const MAX_JOB_PAGE: u32 = 200;

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct JobQuery {
    state: String,
    limit: Option<u32>,
}

pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    query: Result<Query<JobQuery>, QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return error(StatusCode::BAD_REQUEST, "invalid_job_query");
    };
    let limit = query.limit.unwrap_or(50);
    // Only dead letters carry an operator action today; other states are counted in /v1/status.
    if query.state != "dead_letter" || !(1..=MAX_JOB_PAGE).contains(&limit) {
        return error(StatusCode::BAD_REQUEST, "invalid_job_query");
    }
    match tokio::task::spawn_blocking(move || state.storage.list_dead_letter_jobs(limit)).await {
        Ok(Ok(jobs)) => Json(json!({
            "jobs": jobs.iter().map(|job| json!({
                "id": job.id,
                "kind": job.kind,
                "state": "dead_letter",
                "attempts": job.attempts,
                "errorClass": job.error.as_str(),
                "reason": job.reason(),
            })).collect::<Vec<_>>(),
        }))
        .into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn retry(
    State(state): State<Arc<AppState>>,
    id: Result<Path<i64>, PathRejection>,
) -> Response {
    let Ok(Path(id)) = id else {
        return error(StatusCode::BAD_REQUEST, "invalid_job_id");
    };
    let retried = tokio::task::spawn_blocking(move || {
        let now = crate::unix_seconds()?;
        state.storage.retry_dead_letter_job(id, now)
    })
    .await;
    match retried {
        Ok(Ok(JobRetry::Requeued)) => Json(json!({"id": id, "state": "queued"})).into_response(),
        Ok(Ok(JobRetry::NotDeadLetter)) => error(StatusCode::NOT_FOUND, "dead_letter_not_found"),
        Ok(Ok(JobRetry::CeilingReached)) => error(StatusCode::CONFLICT, "retry_ceiling_reached"),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UsageQuery {
    since: Option<i64>,
}

pub(crate) async fn usage_summary(
    State(state): State<Arc<AppState>>,
    query: Result<Query<UsageQuery>, QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return error(StatusCode::BAD_REQUEST, "invalid_usage_query");
    };
    let summary = tokio::task::spawn_blocking(move || {
        // Default to the current UTC month, the window the batch cap is enforced on.
        let since = match query.since {
            Some(since) => since,
            None => asrv_storage::utc_month_start(crate::unix_seconds()?)?,
        };
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>((
            since,
            state.storage.llm_usage_summary(since)?,
        ))
    })
    .await;
    let Ok(Ok((since, rows))) = summary else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    let entries: Vec<Value> = rows
        .iter()
        .map(|row| {
            json!({
                "provider": row.provider,
                "model": row.model,
                "taskClass": row.task_class.as_str(),
                "status": row.status.as_str(),
                "calls": row.calls,
                "promptTokens": row.prompt_tokens,
                "completionTokens": row.completion_tokens,
            })
        })
        .collect();
    Json(json!({"since": since, "entries": entries})).into_response()
}

fn error(status: StatusCode, code: &'static str) -> Response {
    (status, Json(json!({"error": code}))).into_response()
}

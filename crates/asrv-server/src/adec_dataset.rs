//! Project-scoped route outcomes. The hub's review events carry task IDs. The
//! review ledger carries PRs without a task binding, so it cannot supply this join.

use std::{collections::BTreeMap, sync::Arc};

use asrv_index::{ScreenPolicy, screen_identifier};
use asrv_storage::{AdecShadow, AhubLoss, StorageBackend};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    auth::Authenticated,
    http::AppState,
    ingest::{AhubRow, ahub_row_valid, screen_ahub, valid_project_id},
};

const SCHEMA: &str = "agent-decide.route-outcome-set/v1";

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Label {
    CompletedFirstPass,
    CompletedAfterRework,
    Failed,
    Retried,
}

/// The closed subset of agent-decide v1 that asrv emits on both HTTP and stdout.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RouteOutcome {
    schema: String,
    id: String,
    policy_id: String,
    alias: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    effort: Option<String>,
    margin: serde_json::Number,
    outcome_label: Label,
    pii: bool,
}

impl RouteOutcome {
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The shadow export accepts a wider vocabulary than the evaluation set.
    /// Check the identifier policy even for values that fit the wire grammar.
    pub fn valid(&self, policy: &ScreenPolicy) -> bool {
        let token = |s: &str, limit: usize, extra: &[u8]| {
            let alnum = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
            s.len() <= limit
                && s.bytes().next().is_some_and(alnum)
                && s.bytes().all(|c| alnum(c) || extra.contains(&c))
                && screen_identifier(s, policy)
        };
        self.schema == SCHEMA
            && !self.pii
            && self.id.len() == 32
            && self
                .id
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
            && screen_identifier(&self.id, policy)
            && token(&self.policy_id, 50, b"._-")
            && token(&self.alias, 64, b"._/:-")
            && self.effort.as_deref().is_none_or(|s| token(s, 16, b"_-"))
            && self
                .margin
                .as_f64()
                .is_some_and(|n| (0.0..=1.0).contains(&n))
    }
}

#[derive(Default)]
struct Task {
    incomplete: bool,
    reworked: bool,
    start_offset: Option<u64>,
    last_task_offset: u64,
    in_review: bool,
    review_rounds: usize,
    approval_offset: Option<u64>,
}

impl Task {
    // Within an epoch, byte offsets give log order even when timestamps tie.
    fn observe(&mut self, row: &AhubRow, policy: &ScreenPolicy) {
        let (Some(event), Some(state)) = (row.event.as_deref(), row.state.as_deref()) else {
            self.incomplete = true;
            return;
        };
        // A board reset can reuse a task number even in a retained log.
        if matches!(event, "proposed" | "backlogged") {
            *self = Self {
                start_offset: Some(row.offset),
                ..Self::default()
            };
        }
        self.last_task_offset = row.offset;
        self.incomplete |= row.pii || row.private || screen_ahub(row, policy).is_err();
        if state == "in_review" && !self.in_review {
            self.review_rounds += 1;
        }
        self.in_review = state == "in_review";
        self.reworked |= state == "changes_requested"
            || matches!(
                event,
                "changes_requested" | "reopened" | "check failed" | "check run failed"
            );
        if state != "approved" {
            self.approval_offset = None;
        } else if event == "approved" {
            self.approval_offset = Some(row.offset);
        }
    }

    fn label(
        &self,
        route_offset: u64,
        outcome: Option<&str>,
        losses: &[AhubLoss],
    ) -> Option<Label> {
        let start = self.start_offset?;
        if self.incomplete || route_offset < start {
            return None;
        }
        if let Some(approval) = self.approval_offset
            && approval > route_offset
            && losses.iter().any(|gap| {
                if gap.from < approval {
                    // Review rounds accumulate from task start, even before this route.
                    gap.to > start
                } else {
                    // A later gap could hide a reopening. Only this task's
                    // state at or beyond the end can confirm the approval.
                    gap.to > self.last_task_offset
                }
            })
        {
            return None;
        }
        match outcome {
            // These are explicit outcomes of this route. A cancellation alone
            // says nothing about whether the selected model failed or retried.
            Some("failed") => Some(Label::Failed),
            Some("retried") => Some(Label::Retried),
            None | Some("completed" | "unknown") if self.approval_offset? > route_offset => {
                Some(if self.reworked || self.review_rounds > 1 {
                    Label::CompletedAfterRework
                } else {
                    Label::CompletedFirstPass
                })
            }
            _ => None,
        }
    }
}

fn project_route(id: String, shadow: AdecShadow, label: Label) -> Option<RouteOutcome> {
    if shadow.kind.as_deref() != Some("route") || shadow.pii != Some(false) {
        return None;
    }
    Some(RouteOutcome {
        schema: SCHEMA.into(),
        id,
        policy_id: shadow.subject_id?,
        alias: shadow.choice?,
        effort: shadow.effort,
        margin: serde_json::from_str(&shadow.margin?).ok()?,
        outcome_label: label,
        pii: false,
    })
}

fn dataset(
    storage: &dyn StorageBackend,
    project: &str,
    policy: &ScreenPolicy,
) -> asrv_storage::Result<Vec<RouteOutcome>> {
    let mut tasks = BTreeMap::new();
    let mut routes = BTreeMap::new();
    for stored in storage.ahub_route_rows(project)? {
        let row: AhubRow = serde_json::from_str(&stored.row)?;
        if stored.project_id != project
            || !ahub_row_valid(&row, project)
            || row.kind != stored.kind
            || row.epoch != stored.epoch
            || row.offset as i64 != stored.offset
            || row.task_id.map(|id| id as i64) != stored.task_id
        {
            return Err("inconsistent hub event".into());
        }
        if !screen_identifier(&stored.machine_id, policy) {
            continue;
        }
        let key = row
            .task_id
            .map(|id| ((stored.machine_id, stored.epoch), id));
        if row.kind == "task" {
            if let Some(key) = key {
                tasks
                    .entry(key)
                    .or_insert_with(Task::default)
                    .observe(&row, policy);
            }
        } else if let Some(id) = &row.adec_id {
            let applied = key.filter(|_| {
                row.adec_applied == Some(true)
                    && !row.private
                    && !row.pii
                    && screen_ahub(&row, policy).is_ok()
            });
            // The output ID has no machine or task qualifier. A second claim
            // for it must not pick a winner by insertion order.
            routes
                .entry(id.clone())
                .and_modify(|prior| *prior = None)
                .or_insert(applied.map(|key| (key, row.offset)));
        }
    }
    // Read after events so an approval cannot be visible ahead of a loss
    // committed with it. No loss record is inferred from sparse offsets.
    let mut losses = BTreeMap::<_, Vec<_>>::new();
    for (machine, loss) in storage.ahub_losses(project)? {
        losses
            .entry((machine, loss.epoch.clone()))
            .or_default()
            .push(loss);
    }
    let mut result = Vec::new();
    for (id, binding) in routes {
        let Some((key, offset)) = binding else {
            continue;
        };
        let Some(task) = tasks.get(&key) else {
            continue;
        };
        let (stream, _) = &key;
        let gaps = losses.get(stream).map_or(&[][..], Vec::as_slice);
        if let Some(shadow) = storage.adec_shadow(&stream.0, &id)?
            && shadow.project_id == project
            && let Some(label) = task.label(offset, shadow.outcome_label.as_deref(), gaps)
            && let Some(row) = project_route(id, shadow, label)
            && row.valid(policy)
        {
            result.push(row);
        }
    }
    Ok(result)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DatasetQuery {
    project_id: String,
}

pub(crate) async fn adec_dataset(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    query: Result<Query<DatasetQuery>, QueryRejection>,
) -> Response {
    let refusal = |status, error: &str, cause: &str, next: &str| {
        (
            status,
            Json(json!({"error":error,"cause":cause,"nextStep":next})),
        )
            .into_response()
    };
    if identity != Authenticated::Owner {
        return refusal(
            StatusCode::FORBIDDEN,
            "owner_required",
            "Route export requires owner access.",
            "Use an owner bearer token.",
        );
    }
    let policy = Arc::clone(&state.screen_policy).read_owned().await;
    let Some(Query(query)) = query
        .ok()
        .filter(|q| valid_project_id(&q.project_id) && screen_identifier(&q.project_id, &policy))
    else {
        return refusal(
            StatusCode::BAD_REQUEST,
            "invalid_dataset_query",
            "The export requires one screened project.",
            "Supply a single valid projectId.",
        );
    };
    match tokio::task::spawn_blocking(move || {
        dataset(state.storage.as_ref(), &query.project_id, &policy)
    })
    .await
    {
        Ok(Ok(rows)) => Json(rows).into_response(),
        _ => refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "dataset_unavailable",
            "Could not read route evidence.",
            "Check server storage health and retry.",
        ),
    }
}

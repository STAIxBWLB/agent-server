//! `GET /v1/insights/specs`: how often the specs and skills that one project's
//! tasks were given were read, and what followed when they were not. Everything
//! comes from stored hub rows. The review ledger has PRs without a task binding,
//! so its findings are not joined.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use asrv_index::{ScreenPolicy, screen_identifier};
use asrv_storage::StorageBackend;
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    adec_dataset::{Task, parse_event},
    auth::Authenticated,
    http::AppState,
    ingest::{AhubRow, screen_ahub, valid_project_id},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SpecsQuery {
    project_id: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SpecInsights {
    project_id: String,
    review_findings_status: &'static str,
    specs: Report,
    skills: Report,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    measured_task_count: u64,
    excluded_task_count: u64,
    without_receipt_task_count: u64,
    items: Vec<Item>,
    #[serde(skip)]
    tallies: BTreeMap<String, Tally>,
}

#[derive(Default)]
struct Tally {
    exposed: u64,
    read: u64,
    unread_settled: u64,
    unread_failed: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Item {
    id: String,
    exposed_count: u64,
    read_count: u64,
    read_rate: Option<f64>,
    unread_settled_count: u64,
    unread_failed_count: u64,
    unread_failure_rate: Option<f64>,
}

fn rate(part: u64, whole: u64) -> Option<f64> {
    (whole > 0).then(|| part as f64 / whole as f64)
}

/// First offsets at which one task's receipts of one kind named each ID.
#[derive(Default)]
struct Receipts {
    seen: bool,
    unknown: bool,
    exposed: HashMap<String, u64>,
    read: HashMap<String, u64>,
}

impl Receipts {
    fn observe(&mut self, row: &AhubRow, policy: &ScreenPolicy) {
        self.seen = true;
        let Some((exposed, read)) = row
            .receipt_ids()
            .filter(|_| screen_ahub(row, policy).is_ok())
        else {
            self.unknown = true;
            return;
        };
        for id in exposed {
            self.exposed.entry(id.clone()).or_insert(row.offset);
        }
        for id in read {
            self.read.entry(id.into()).or_insert(row.offset);
        }
    }
}

#[derive(Default)]
struct Evidence {
    task: Task,
    specs: Receipts,
    skills: Receipts,
}

impl Report {
    fn add(&mut self, task: &Task, receipts: Receipts, last_loss_end: u64) {
        if receipts.unknown || task.complete_from(last_loss_end).is_none() {
            self.excluded_task_count += 1;
            return;
        }
        if !receipts.seen {
            self.without_receipt_task_count += 1;
            return;
        }
        self.measured_task_count += 1;
        for (id, exposed_at) in receipts.exposed {
            let read_at = receipts.read.get(&id);
            let tally = self.tallies.entry(id).or_default();
            tally.exposed += 1;
            tally.read += u64::from(read_at.is_some());
            if let Some((settled_at, failed)) = task.result_after(exposed_at)
                && read_at.is_none_or(|at| *at > settled_at)
            {
                tally.unread_settled += 1;
                tally.unread_failed += u64::from(failed);
            }
        }
    }

    fn finish(mut self) -> Self {
        self.items = std::mem::take(&mut self.tallies)
            .into_iter()
            .map(|(id, tally)| Item {
                id,
                exposed_count: tally.exposed,
                read_count: tally.read,
                read_rate: rate(tally.read, tally.exposed),
                unread_settled_count: tally.unread_settled,
                unread_failed_count: tally.unread_failed,
                unread_failure_rate: rate(tally.unread_failed, tally.unread_settled),
            })
            .collect();
        self
    }
}

// ponytail: holds one project's whole task and receipt history in memory, as
// the digest does. Page by task once a project outgrows that.
fn build(
    storage: &dyn StorageBackend,
    project: String,
    policy: &ScreenPolicy,
) -> asrv_storage::Result<SpecInsights> {
    // Read the rows first: a loss committed in between can only exclude more.
    let rows = storage.ahub_kind_rows(&project, &["task", "skill_read", "spec_read"])?;
    let mut loss_ends = HashMap::<_, u64>::new();
    for (machine, loss) in storage.ahub_losses(&project)? {
        let end = loss_ends.entry((machine, loss.epoch)).or_default();
        *end = loss.to.max(*end);
    }
    let (mut specs, mut skills) = (Report::default(), Report::default());
    let mut settle = |stream: &(String, String), evidence: Evidence| {
        let end = loss_ends.get(stream).copied().unwrap_or_default();
        specs.add(&evidence.task, evidence.specs, end);
        skills.add(&evidence.task, evidence.skills, end);
    };
    let mut tasks = HashMap::<_, Evidence>::new();
    for stored in rows {
        let row = parse_event(&stored, &project)?;
        let Some(task_id) = row.task_id else {
            continue;
        };
        let key = ((stored.machine_id, stored.epoch), task_id);
        // A reused task number starts a new task.
        if Task::starts(&row)
            && let Some(previous) = tasks.remove(&key)
        {
            settle(&key.0, previous);
        }
        let evidence = tasks.entry(key).or_default();
        match row.kind.as_str() {
            "task" => evidence.task.observe(&row, policy),
            "spec_read" => evidence.specs.observe(&row, policy),
            _ => evidence.skills.observe(&row, policy),
        }
    }
    for ((stream, _), evidence) in tasks {
        settle(&stream, evidence);
    }
    Ok(SpecInsights {
        project_id: project,
        review_findings_status: "not_joined",
        specs: specs.finish(),
        skills: skills.finish(),
    })
}

pub(crate) fn refusal(status: StatusCode, error: &str, cause: &str, next: &str) -> Response {
    (
        status,
        Json(json!({"error":error,"cause":cause,"nextStep":next})),
    )
        .into_response()
}

/// Answer one owner request about one screened project. `project` is `None` when
/// the query was malformed.
pub(crate) async fn respond(
    state: Arc<AppState>,
    identity: Authenticated,
    project: Option<String>,
    build: impl FnOnce(&dyn StorageBackend, String, &ScreenPolicy) -> asrv_storage::Result<Response>
    + Send
    + 'static,
) -> Response {
    if identity != Authenticated::Owner {
        return refusal(
            StatusCode::FORBIDDEN,
            "owner_required",
            "Insights require owner access.",
            "Use an owner bearer token.",
        );
    }
    let policy = Arc::clone(&state.screen_policy).read_owned().await;
    let Some(project) = project.filter(|id| valid_project_id(id) && screen_identifier(id, &policy))
    else {
        return refusal(
            StatusCode::BAD_REQUEST,
            "invalid_insights_query",
            "The report requires one screened project.",
            "Supply a single projectId and no unknown parameter.",
        );
    };
    let storage = Arc::clone(&state.storage);
    match tokio::task::spawn_blocking(move || build(storage.as_ref(), project, &policy)).await {
        Ok(Ok(response)) => response,
        _ => refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "insights_unavailable",
            "Could not read the stored rows.",
            "Check server storage health, then start the report again.",
        ),
    }
}

pub(crate) async fn specs(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    query: Result<Query<SpecsQuery>, QueryRejection>,
) -> Response {
    let project = query.ok().map(|Query(q)| q.project_id);
    respond(state, identity, project, |storage, project, policy| {
        Ok(Json(build(storage, project, policy)?).into_response())
    })
    .await
}

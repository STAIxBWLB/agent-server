//! `GET /v1/insights/specs`: how often the specs and skills that one project's
//! tasks were given were read, and what followed when they were not. Everything
//! comes from stored hub rows. The review ledger has PRs without a task binding,
//! so its findings are not joined.

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::{Duration, Instant},
};

use asrv_index::{ScreenPolicy, screen_identifier};
use asrv_storage::{AhubDigestRow, StorageBackend};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::QueryRejection},
    http::{StatusCode, header::CONNECTION},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    adec_dataset::{CLOSE, Cursors, MAX_PAGE, PAGE_TIME, Task, kind_page, parse_event},
    auth::Authenticated,
    http::AppState,
    ingest::{AhubRow, screen_ahub, valid_project_id},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReportQuery {
    project_id: String,
    cursor: Option<String>,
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
    stale: u64,
    unmeasured: u64,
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
    /// Exposures to a spec behind its source, and those with neither a `fresh` nor a
    /// `stale` state. Absent on skills, which have no freshness.
    #[serde(skip_serializing_if = "Option::is_none")]
    stale_spec_refs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    unmeasured_spec_refs: Option<u64>,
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
    /// The first state recorded for each ID. It can come in a later row than the
    /// exposure, even after a read.
    states: HashMap<String, String>,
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
        for (id, state) in row.spec_states() {
            self.states.entry(id.into()).or_insert(state.into());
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
            let state = receipts.states.get(&id).map(String::as_str);
            let tally = self.tallies.entry(id).or_default();
            tally.exposed += 1;
            tally.read += u64::from(read_at.is_some());
            tally.stale += u64::from(state == Some("stale"));
            tally.unmeasured += u64::from(!matches!(state, Some("stale" | "fresh")));
            if let Some((settled_at, failed)) = task.result_after(exposed_at)
                && read_at.is_none_or(|at| *at > settled_at)
            {
                tally.unread_settled += 1;
                tally.unread_failed += u64::from(failed);
            }
        }
    }

    fn finish(mut self, freshness: bool) -> Self {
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
                stale_spec_refs: freshness.then_some(tally.stale),
                unmeasured_spec_refs: freshness.then_some(tally.unmeasured),
            })
            .collect();
        self
    }
}

/// One log of one collector machine.
type Stream = (String, String);

/// The task histories read so far. ponytail: they stay in memory between requests, so
/// few reports may be pending. Keep the tallies per loss range instead if that grows.
#[derive(Default)]
pub(crate) struct Pending {
    after: Option<(String, i64)>,
    tasks: HashMap<(Stream, u64), Evidence>,
    /// Tasks whose number was reused since.
    ended: Vec<(Stream, Evidence)>,
}

pub(crate) type SpecsCursors = Cursors<Pending, MAX_PENDING>;

impl Pending {
    fn observe(&mut self, stored: AhubDigestRow, source: &Source) -> asrv_storage::Result<()> {
        let row = parse_event(&stored, source.project)?;
        let Some(task_id) = row.task_id else {
            return Ok(());
        };
        let key = ((stored.machine_id, stored.epoch), task_id);
        // A reused task number starts a new task.
        if Task::starts(&row)
            && let Some(previous) = self.tasks.remove(&key)
        {
            self.ended.push((key.0.clone(), previous));
        }
        let evidence = self.tasks.entry(key).or_default();
        match row.kind.as_str() {
            "task" => evidence.task.observe(&row, source.policy),
            "spec_read" => evidence.specs.observe(&row, source.policy),
            _ => evidence.skills.observe(&row, source.policy),
        }
        Ok(())
    }

    fn read(&mut self, source: &Source) -> asrv_storage::Result<Option<Response>> {
        loop {
            let kinds = ["task", "skill_read", "spec_read"];
            let (rows, done) = source.page(&kinds, &mut self.after)?;
            for stored in rows {
                self.observe(stored, source)?;
            }
            if done {
                break;
            }
            if source.expired() {
                return Ok(None);
            }
        }
        // Read the losses last: one committed in between can only exclude more.
        let mut loss_ends = HashMap::<_, u64>::new();
        for (machine, loss) in source.storage.ahub_losses(source.project)? {
            let end = loss_ends.entry((machine, loss.epoch)).or_default();
            *end = loss.to.max(*end);
        }
        let (mut specs, mut skills) = (Report::default(), Report::default());
        let open = self.tasks.drain().map(|((stream, _), task)| (stream, task));
        for (stream, evidence) in self.ended.drain(..).chain(open) {
            let end = loss_ends.get(&stream).copied().unwrap_or_default();
            specs.add(&evidence.task, evidence.specs, end);
            skills.add(&evidence.task, evidence.skills, end);
        }
        let report = SpecInsights {
            project_id: source.project.into(),
            review_findings_status: "not_joined",
            specs: specs.finish(true),
            skills: skills.finish(false),
        };
        Ok(Some(Json(report).into_response()))
    }
}

/// Unfinished reports kept per endpoint.
pub(crate) const MAX_PENDING: usize = 8;

/// How much one request reads: pages of `rows` until `time` has passed. Tests put a
/// smaller one in the request's extensions, which no client can set.
#[derive(Clone, Copy)]
pub(crate) struct Slice {
    pub(crate) rows: usize,
    pub(crate) time: Duration,
}

impl Default for Slice {
    fn default() -> Self {
        Self {
            rows: MAX_PAGE,
            time: PAGE_TIME,
        }
    }
}

/// What one request of a report reads from.
pub(crate) struct Source<'a> {
    pub(crate) storage: &'a dyn StorageBackend,
    pub(crate) project: &'a str,
    pub(crate) policy: &'a ScreenPolicy,
    pub(crate) rows: usize,
    pub(crate) deadline: Instant,
}

impl Source<'_> {
    pub(crate) fn page(
        &self,
        kinds: &[&str],
        after: &mut Option<(String, i64)>,
    ) -> asrv_storage::Result<(Vec<AhubDigestRow>, bool)> {
        kind_page(self.storage, self.project, kinds, after, self.rows)
    }

    pub(crate) fn expired(&self) -> bool {
        Instant::now() >= self.deadline
    }
}

pub(crate) fn refusal(status: StatusCode, error: &str, cause: &str, next: &str) -> Response {
    (
        status,
        Json(json!({"error":error,"cause":cause,"nextStep":next})),
    )
        .into_response()
}

/// Answer one owner request for a report about one screened project. `read` continues
/// the pending report and returns `None` when its time ran out first, after at least
/// one page. An HTTP connection can end before a long report does, so the client then
/// gets a cursor for the next request.
pub(crate) async fn respond<T: Default + Send + 'static>(
    state: Arc<AppState>,
    identity: Authenticated,
    cursors: Cursors<T, MAX_PENDING>,
    slice: Option<Extension<Slice>>,
    query: Result<Query<ReportQuery>, QueryRejection>,
    read: fn(&mut T, &Source) -> asrv_storage::Result<Option<Response>>,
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
    let Some(Query(query)) = query
        .ok()
        .filter(|q| valid_project_id(&q.project_id) && screen_identifier(&q.project_id, &policy))
    else {
        return refusal(
            StatusCode::BAD_REQUEST,
            "invalid_insights_query",
            "The report requires one screened project.",
            "Supply a single projectId, at most one cursor and no unknown parameter.",
        );
    };
    let mut pending = match &query.cursor {
        None => T::default(),
        Some(token) => {
            let Some(pending) = cursors.take(token, &query.project_id, &policy) else {
                return refusal(
                    StatusCode::BAD_REQUEST,
                    "invalid_insights_cursor",
                    "The report cursor is invalid, expired or no longer matches the project or policy.",
                    "Repeat the request without a cursor.",
                );
            };
            pending
        }
    };
    let slice = slice.map(|Extension(slice)| slice).unwrap_or_default();
    let result = tokio::task::spawn_blocking(move || {
        let project = query.project_id;
        let source = Source {
            storage: state.storage.as_ref(),
            project: &project,
            policy: &policy,
            rows: slice.rows,
            deadline: Instant::now() + slice.time,
        };
        if let Some(response) = read(&mut pending, &source)? {
            return Ok(response);
        }
        let next = cursors
            .save(project.clone(), &policy, pending)
            .ok_or("report cursor unavailable")?;
        let body = json!({"projectId":project,"nextCursor":next});
        let close = [(CONNECTION, CLOSE)];
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(
            (StatusCode::ACCEPTED, close, Json(body)).into_response(),
        )
    })
    .await;
    match result {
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
    Extension(cursors): Extension<SpecsCursors>,
    slice: Option<Extension<Slice>>,
    query: Result<Query<ReportQuery>, QueryRejection>,
) -> Response {
    respond(state, identity, cursors, slice, query, Pending::read).await
}

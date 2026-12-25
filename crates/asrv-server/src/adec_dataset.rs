//! Project-scoped route outcomes. The hub's review events carry task IDs. The
//! review ledger carries PRs without a task binding, so it cannot supply this join.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use asrv_index::{ScreenPolicy, screen_identifier};
use asrv_storage::{
    AdecShadow, AhubDigestRow, AhubRouteKey, AhubTaskKey, DatasetSnapshot, StorageBackend,
};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::QueryRejection},
    http::{
        HeaderValue, StatusCode,
        header::{ALLOW, CONNECTION},
    },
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

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Label {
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
    pub(crate) policy_id: String,
    pub(crate) alias: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) effort: Option<String>,
    margin: serde_json::Number,
    pub(crate) outcome_label: Label,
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

/// One task's review history, also used by the spec and skill insights.
#[derive(Default)]
pub(crate) struct Task {
    incomplete: bool,
    /// Offset of every rework, in log order.
    reworks: Vec<u64>,
    start_offset: Option<u64>,
    state: String,
    review_offset: Option<u64>,
    approval_offset: Option<u64>,
}

impl Task {
    /// A board reset can reuse a task number even in a retained log.
    pub(crate) fn starts(row: &AhubRow) -> bool {
        matches!(row.event.as_deref(), Some("proposed" | "backlogged"))
    }

    // Within an epoch, byte offsets give log order even when timestamps tie.
    pub(crate) fn observe(&mut self, row: &AhubRow, policy: &ScreenPolicy) {
        let (Some(event), Some(state)) = (row.event.as_deref(), row.state.as_deref()) else {
            self.incomplete = true;
            return;
        };
        if Self::starts(row) {
            *self = Self {
                start_offset: Some(row.offset),
                ..Self::default()
            };
        }
        self.incomplete |= row.pii || row.private || screen_ahub(row, policy).is_err();
        let entered = |name| state == name && self.state != name;
        let mut rework = entered("changes_requested")
            || matches!(
                event,
                "changes_requested" | "reopened" | "check failed" | "check run failed"
            );
        if entered("in_review") {
            // A second round is itself the rework only when no event since the
            // previous round has already recorded it.
            rework |= self
                .review_offset
                .is_some_and(|round| self.reworks.last().is_none_or(|last| *last <= round));
            self.review_offset = Some(row.offset);
        }
        if rework {
            self.reworks.push(row.offset);
        }
        self.state = state.into();
        if state != "approved" {
            self.approval_offset = None;
        } else if event == "approved" {
            self.approval_offset = Some(row.offset);
        }
    }

    /// The start of a history with no known gap. Even a later approved state
    /// cannot rule out a missed review cycle.
    pub(crate) fn complete_from(&self, last_loss_end: u64) -> Option<u64> {
        self.start_offset
            .filter(|start| !self.incomplete && last_loss_end <= *start)
    }

    /// Where the result after `offset` stands, and whether it was a rework. There
    /// is none until an approval stands, or open tasks could only add failures.
    /// Any rework then outranks an approval, even one that came before it.
    pub(crate) fn result_after(&self, offset: u64) -> Option<(u64, bool)> {
        let approval = self.approval_offset.filter(|at| *at > offset)?;
        let rework = self.reworks.iter().find(|at| **at > offset);
        Some(rework.map_or((approval, false), |at| (*at, true)))
    }

    fn label(&self, route_offset: u64, outcome: Option<&str>, last_loss_end: u64) -> Option<Label> {
        if route_offset < self.complete_from(last_loss_end)? {
            return None;
        }
        match outcome {
            // These are explicit outcomes of this route. A cancellation alone
            // says nothing about whether the selected model failed or retried.
            Some("failed") => Some(Label::Failed),
            Some("retried") => Some(Label::Retried),
            None | Some("completed" | "unknown") if self.approval_offset? > route_offset => {
                Some(if self.reworks.is_empty() {
                    Label::CompletedFirstPass
                } else {
                    Label::CompletedAfterRework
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

// Candidate and history limits apply even when every row is filtered out.
// A validated RouteOutcome has at most 162 ASCII token bytes plus fixed
// JSON fields and a bounded JSON number. 256 rows fit well below 16 MiB.
pub(crate) const MAX_PAGE: usize = 256;
const READ_BATCH: usize = 16;
pub(crate) const PAGE_TIME: Duration = Duration::from_secs(6);
const CURSOR_TTL: Duration = Duration::from_secs(300);

struct History {
    key: AhubTaskKey,
    route_offset: u64,
    after: i64,
    task: Task,
}

// All claims for an ID are adjacent. Delay evaluation until the next ID or
// EOF, so even a duplicate in another epoch or on the next page disqualifies it.
struct Claim {
    id: String,
    history: Option<History>,
}

#[derive(Default)]
pub(crate) struct Scan {
    revision: Option<i64>,
    after: Option<AhubRouteKey>,
    pending: Option<Claim>,
}

struct Budget {
    deadline: Instant,
    history_rows: usize,
    progressed: bool,
}

impl Budget {
    // A slow first read can exhaust the time budget. A fresh cursor is only
    // useful once this page has consumed a route or advanced its task history.
    fn should_yield(&self) -> bool {
        self.progressed && Instant::now() >= self.deadline
    }
}

pub(crate) fn parse_event(stored: &AhubDigestRow, project: &str) -> asrv_storage::Result<AhubRow> {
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
    Ok(row)
}

/// The next page of a project's rows of the given kinds, and whether it is the last.
/// `after` is the place in the log between pages.
pub(crate) fn kind_page(
    storage: &dyn StorageBackend,
    project: &str,
    kinds: &[&str],
    after: &mut Option<(String, i64)>,
    limit: usize,
) -> asrv_storage::Result<(Vec<AhubDigestRow>, bool)> {
    let from = after
        .as_ref()
        .map(|(epoch, offset)| (epoch.as_str(), *offset));
    let rows = storage.ahub_kind_page(project, kinds, from, limit)?;
    if let Some(last) = rows.last() {
        *after = Some((last.epoch.clone(), last.offset));
    }
    let done = rows.len() < limit;
    Ok((rows, done))
}

impl Scan {
    // Return false when the current task needs another slice. No outcome is
    // visible until the last event has been examined, including later resets.
    fn finish(
        &mut self,
        storage: &dyn StorageBackend,
        snapshot: DatasetSnapshot<'_>,
        policy: &ScreenPolicy,
        budget: &mut Budget,
        rows: &mut Vec<RouteOutcome>,
    ) -> asrv_storage::Result<bool> {
        let Some(Claim {
            id,
            history: Some(history),
        }) = self.pending.as_mut()
        else {
            self.pending = None;
            return Ok(true);
        };
        let key = &history.key;
        loop {
            if budget.history_rows == 0 || budget.should_yield() {
                return Ok(false);
            }
            let n = READ_BATCH.min(budget.history_rows);
            let events = storage.ahub_task_page(snapshot, key, history.after, n)?;
            let count = events.len();
            for stored in events {
                let row = parse_event(&stored, snapshot.project)?;
                history.task.observe(&row, policy);
                history.after = stored.offset;
                budget.history_rows -= 1;
                budget.progressed = true;
                if budget.should_yield() {
                    return Ok(false);
                }
            }
            if count < n {
                break;
            }
        }
        // Use the same snapshot for the full loss range and the shadow.
        let end = storage.ahub_loss_end(snapshot, &key.machine, &key.epoch)?;
        if let Some(shadow) = storage.adec_shadow_at(snapshot, &key.machine, id)?
            && shadow.project_id == snapshot.project
            && let Some(label) =
                history
                    .task
                    .label(history.route_offset, shadow.outcome_label.as_deref(), end)
            && let Some(row) = project_route(id.clone(), shadow, label)
            && row.valid(policy)
        {
            rows.push(row);
        }
        self.pending = None;
        Ok(true)
    }

    pub(crate) fn page(
        &mut self,
        storage: &dyn StorageBackend,
        snapshot: DatasetSnapshot<'_>,
        policy: &ScreenPolicy,
        limit: usize,
        deadline: Instant,
    ) -> asrv_storage::Result<(Vec<RouteOutcome>, bool)> {
        let mut rows = Vec::new();
        let mut budget = Budget {
            deadline,
            history_rows: limit * 8,
            progressed: false,
        };
        let mut remaining = limit;
        loop {
            // One extra key distinguishes an ID boundary from a duplicate.
            // Never advance past a route until its preceding group is settled.
            let n = READ_BATCH.min(remaining + 1);
            let events = storage.ahub_route_page(snapshot, self.after.as_ref(), n)?;
            let count = events.len();
            for stored in events {
                let row = parse_event(&stored, snapshot.project)?;
                let Some(id) = row.adec_id.as_ref() else {
                    return Err("route key missing".into());
                };
                if self.pending.as_ref().is_some_and(|claim| claim.id != *id)
                    && !self.finish(storage, snapshot, policy, &mut budget, &mut rows)?
                {
                    return Ok((rows, false));
                }
                if remaining == 0 || rows.len() == limit || budget.should_yield() {
                    return Ok((rows, false));
                }
                self.after = Some(AhubRouteKey {
                    id: id.clone(),
                    epoch: stored.epoch.clone(),
                    offset: stored.offset,
                });
                remaining -= 1;
                budget.progressed = true;
                if !screen_identifier(&stored.machine_id, policy) {
                    continue;
                }
                if let Some(claim) = &mut self.pending {
                    claim.history = None;
                    continue;
                }
                let history = stored
                    .task_id
                    .filter(|_| {
                        row.adec_applied == Some(true)
                            && !row.private
                            && !row.pii
                            && screen_ahub(&row, policy).is_ok()
                    })
                    .map(|task_id| History {
                        key: AhubTaskKey {
                            machine: stored.machine_id,
                            epoch: stored.epoch,
                            task_id,
                        },
                        route_offset: row.offset,
                        after: -1,
                        task: Task::default(),
                    });
                self.pending = Some(Claim {
                    id: id.clone(),
                    history,
                });
            }
            if count < n {
                let done = self.finish(storage, snapshot, policy, &mut budget, &mut rows)?;
                return Ok((rows, done));
            }
        }
    }

    /// The next page of the revision that the first page pinned. `None` means
    /// that the revision is no longer retained.
    pub(crate) fn pinned_page(
        &mut self,
        storage: &dyn StorageBackend,
        project: &str,
        policy: &ScreenPolicy,
        limit: usize,
        deadline: Instant,
    ) -> asrv_storage::Result<Option<(Vec<RouteOutcome>, bool)>> {
        // Both drivers reconstruct the same committed revision for every
        // lookup. Compaction can race any of them, so check again before
        // publishing a page. No transaction survives the HTTP request.
        let (floor, current) = storage.adec_dataset_window(project)?;
        let revision = *self.revision.get_or_insert(current);
        if !(floor..=current).contains(&revision) {
            return Ok(None);
        }
        let snapshot = DatasetSnapshot { project, revision };
        let page = self.page(storage, snapshot, policy, limit, deadline)?;
        let (floor, current) = storage.adec_dataset_window(project)?;
        Ok((floor..=current).contains(&revision).then_some(page))
    }
}

/// Sent with every cursor. A connection has one lifetime for all its requests, and a
/// cursor works once, so the next request needs a new connection.
pub(crate) const CLOSE: HeaderValue = HeaderValue::from_static("close");

/// Axum answers HEAD with the GET handler, which would use up a cursor and then drop
/// the body that names the next one.
pub(crate) async fn refuse_head() -> Response {
    (StatusCode::METHOD_NOT_ALLOWED, [(ALLOW, "GET")]).into_response()
}

// A cursor holds a revision and one incremental task. Keep private join keys
// and screening state off the wire, and release connections between requests.
struct Continuation<T> {
    token: String,
    project: String,
    policy: ScreenPolicy,
    scan: T,
    expires: Instant,
}

/// At most `MAX` unfinished scans of one endpoint. Each endpoint has its own
/// type, so a cursor never continues the scan of another one.
pub(crate) struct Cursors<T, const MAX: usize>(Arc<Mutex<VecDeque<Continuation<T>>>>);

pub(crate) type ExportCursors = Cursors<Scan, 128>;

impl<T, const MAX: usize> Default for Cursors<T, MAX> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<T, const MAX: usize> Clone for Cursors<T, MAX> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T, const MAX: usize> Cursors<T, MAX> {
    pub(crate) fn take(&self, token: &str, project: &str, policy: &ScreenPolicy) -> Option<T> {
        let mut cursors = self.0.lock().ok()?;
        let now = Instant::now();
        let index = cursors.iter().position(|entry| {
            entry.token == token
                && entry.project == project
                && entry.expires > now
                && entry.policy == *policy
        })?;
        cursors.remove(index).map(|entry| entry.scan)
    }

    pub(crate) fn save(&self, project: String, policy: &ScreenPolicy, scan: T) -> Option<String> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).ok()?;
        let token = hex::encode(nonce);
        let mut cursors = self.0.lock().ok()?;
        let now = Instant::now();
        // Insertion order breaks ties even when several cursors share a deadline.
        // Abandoned exports must not block new ones.
        while cursors.front().is_some_and(|entry| entry.expires <= now) {
            cursors.pop_front();
        }
        if cursors.len() >= MAX {
            cursors.pop_front();
        }
        cursors.push_back(Continuation {
            token: token.clone(),
            project,
            policy: policy.clone(),
            scan,
            expires: now + CURSOR_TTL,
        });
        Some(token)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DatasetPage {
    pub rows: Vec<RouteOutcome>,
    #[serde(deserialize_with = "Option::deserialize")]
    pub next_cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DatasetQuery {
    project_id: String,
    limit: Option<usize>,
    cursor: Option<String>,
}

pub(crate) async fn adec_dataset(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Extension(cursors): Extension<ExportCursors>,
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
    let Some(Query(query)) = query.ok().filter(|q| {
        valid_project_id(&q.project_id)
            && screen_identifier(&q.project_id, &policy)
            && q.limit.is_none_or(|n| (1..=MAX_PAGE).contains(&n))
    }) else {
        return refusal(
            StatusCode::BAD_REQUEST,
            "invalid_dataset_query",
            "The export requires one screened project and a valid page size.",
            "Supply a single projectId, at most one cursor and an optional limit from 1 to 256.",
        );
    };
    let mut scan = match &query.cursor {
        None => Scan::default(),
        Some(token) => {
            let Some(scan) = cursors.take(token, &query.project_id, &policy) else {
                return refusal(
                    StatusCode::BAD_REQUEST,
                    "invalid_dataset_cursor",
                    "The export cursor is invalid, expired or no longer matches the project or policy.",
                    "Restart the export from its first page.",
                );
            };
            scan
        }
    };
    let legacy = query.limit.is_none() && query.cursor.is_none();
    let result = tokio::task::spawn_blocking(move || {
        let Some((rows, done)) = scan.pinned_page(
            state.storage.as_ref(),
            &query.project_id,
            &policy,
            query.limit.unwrap_or(MAX_PAGE),
            Instant::now() + PAGE_TIME,
        )?
        else {
            return Ok(None);
        };
        let next_cursor = if done {
            None
        } else {
            Some(
                cursors
                    .save(query.project_id, &policy, scan)
                    .ok_or("export cursor unavailable")?,
            )
        };
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Some(DatasetPage { rows, next_cursor }))
    })
    .await;
    match result {
        // A legacy array must always be complete. An older CLI will refuse
        // the envelope instead of silently accepting the first page.
        Ok(Ok(Some(page))) if legacy && page.next_cursor.is_none() => {
            Json(page.rows).into_response()
        }
        Ok(Ok(Some(page))) => {
            let unfinished = page.next_cursor.is_some();
            let mut response = Json(page).into_response();
            if unfinished {
                response.headers_mut().insert(CONNECTION, CLOSE);
            }
            response
        }
        Ok(Ok(None)) => refusal(
            StatusCode::CONFLICT,
            "dataset_changed",
            "The route evidence for this snapshot is no longer available.",
            "Restart the export from the first page to use a new snapshot.",
        ),
        _ => refusal(
            StatusCode::SERVICE_UNAVAILABLE,
            "dataset_unavailable",
            "Could not read route evidence or reserve a continuation.",
            "Check server storage health and restart the export.",
        ),
    }
}

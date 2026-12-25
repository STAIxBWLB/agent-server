//! Deterministic, insight-group fenced summaries of stored agent-hub events.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use asrv_index::lineage::LineageScope;
use asrv_storage::{
    ProposalKind, ProposalQuery, ProposalStatus, ProposalTarget, SkillCandidate, StorageBackend,
    skill_candidate_group_sha256,
};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::json;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use crate::adec_dataset::{MAX_PAGE, kind_page};

const MAX_WINDOW_SECONDS: u64 = 365 * 24 * 60 * 60;
const MAX_FAILURE_CLUSTERS: usize = 10;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DigestResponse {
    pub generated_at: String,
    pub window: String,
    pub since: String,
    pub groups: Vec<InsightGroupDigest>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InsightGroupDigest {
    pub id: String,
    pub scopes: Vec<String>,
    pub projects: Vec<String>,
    pub throughput: Throughput,
    pub unknown_metadata: UnknownMetadata,
    pub usage: Vec<ModelUsage>,
    pub failure_clusters: Vec<FailureCluster>,
    pub consolidation_proposals: Vec<ConsolidationProposal>,
    pub stalled_tasks: Vec<StalledTask>,
    pub unknown_current_task_states: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Throughput {
    /// `None` means at least one task outcome in the window is unknown.
    pub completed: Option<u64>,
    pub known_completed: u64,
    /// `None` means at least one task outcome in the window is unknown.
    pub cancelled: Option<u64>,
    pub known_cancelled: u64,
    pub by_class: Vec<ClassThroughput>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ClassThroughput {
    pub class: Option<String>,
    pub completed: u64,
    pub cancelled: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnknownMetadata {
    pub task_event_rows: u64,
    pub task_state_rows: u64,
    pub task_class_rows: u64,
    pub task_timestamp_rows: u64,
    pub usage_provider_rows: u64,
    pub usage_model_rows: u64,
    pub usage_timestamp_rows: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelUsage {
    pub provider: Option<String>,
    pub served_model: Option<String>,
    pub events: u64,
    pub input_tokens: Option<u64>,
    pub input_token_unknown_rows: u64,
    pub output_tokens: Option<u64>,
    pub output_token_unknown_rows: u64,
    pub total_tokens: Option<u64>,
    pub total_token_unknown_rows: u64,
    /// The upstream events export carries token counts, not billed currency.
    pub spend_usd: Option<f64>,
    pub spend_status: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureCluster {
    pub candidate_id: String,
    pub kind: String,
    pub status: String,
    pub occurrences: usize,
    pub task_count: usize,
    pub pull_request_count: usize,
    pub source_refs: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsolidationProposal {
    pub id: i64,
    pub project: String,
    pub created_at: String,
    /// Proposal storage does not persist a margin value.
    pub margin: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StalledTask {
    pub project: String,
    pub task_id: i64,
    pub state: String,
    pub class: Option<String>,
    pub last_event: Option<String>,
    pub last_updated_at: String,
    pub machine_id: String,
}

#[derive(Debug, thiserror::Error)]
pub enum DigestError {
    #[error("invalid digest window")]
    InvalidWindow,
    #[error("invalid timestamp in digest window")]
    InvalidTime,
    #[error("digest storage query failed")]
    Storage,
    #[error("invalid insight group configuration")]
    InvalidGroups,
}

#[derive(Default)]
pub(crate) struct Counter {
    pub(crate) sum: u64,
    pub(crate) unknown: u64,
}

impl Counter {
    pub(crate) fn add(&mut self, value: Option<u64>) {
        match value {
            Some(value) => self.sum = self.sum.saturating_add(value),
            None => self.unknown += 1,
        }
    }

    pub(crate) fn value(&self) -> Option<u64> {
        (self.unknown == 0).then_some(self.sum)
    }
}

#[derive(Default)]
struct UsageAccumulator {
    events: u64,
    input: Counter,
    output: Counter,
    total: Counter,
}

#[derive(Default)]
struct TaskHistory {
    unknown_timestamp: bool,
    latest_key: Option<(i128, String, i64)>,
    latest_at: Option<String>,
    latest_state: Option<String>,
    latest_class: Option<String>,
    latest_event: Option<String>,
}

struct TaskTransition {
    at: OffsetDateTime,
    epoch: String,
    offset: i64,
    state: Option<String>,
    class: Option<String>,
}

/// Parse the documented `1h`, `7d` and similar windows. The longest accepted interval is one year.
pub fn window_seconds(window: &str) -> Option<u64> {
    let unit = window.chars().last()?;
    let number = &window[..window.len() - unit.len_utf8()];
    if number.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let multiplier = match unit {
        'h' => 60 * 60,
        'd' => 24 * 60 * 60,
        'w' => 7 * 24 * 60 * 60,
        _ => return None,
    };
    let seconds = number.parse::<u64>().ok()?.checked_mul(multiplier)?;
    (seconds > 0 && seconds <= MAX_WINDOW_SECONDS).then_some(seconds)
}

pub(crate) fn build_digest(
    storage: &dyn StorageBackend,
    groups: &[BTreeSet<LineageScope>],
    window: &str,
    generated_time: OffsetDateTime,
) -> Result<DigestResponse, DigestError> {
    let seconds = window_seconds(window).ok_or(DigestError::InvalidWindow)?;
    let since_time = generated_time
        .checked_sub(time::Duration::seconds(seconds as i64))
        .ok_or(DigestError::InvalidTime)?;
    let since = since_time
        .format(&Rfc3339)
        .map_err(|_| DigestError::InvalidTime)?;
    let generated_at = generated_time
        .format(&Rfc3339)
        .map_err(|_| DigestError::InvalidTime)?;
    let mut summaries = Vec::new();
    for group in groups {
        let scopes = group.iter().cloned().collect::<Vec<_>>();
        let projects = scopes
            .iter()
            .filter(|scope| scope.kind == asrv_index::lineage::ScopeKind::Project)
            .map(|scope| scope.id.clone())
            .collect::<Vec<_>>();
        if projects.is_empty() {
            continue;
        }
        let candidates = skill_candidates_for_group(storage, &scopes)?;
        summaries.push(build_group_digest(
            storage,
            &scopes,
            &projects,
            &candidates,
            &since,
            generated_time,
        )?);
    }
    Ok(DigestResponse {
        generated_at,
        window: window.into(),
        since,
        groups: summaries,
    })
}

fn skill_candidates_for_group(
    storage: &dyn StorageBackend,
    scopes: &[LineageScope],
) -> Result<Vec<SkillCandidate>, DigestError> {
    let group_sha256 = skill_candidate_group_sha256(scopes);
    let mut candidates = Vec::new();
    let mut after_id: Option<String> = None;
    loop {
        let page = storage
            .list_skill_candidates_for_group(&group_sha256, after_id.as_deref())
            .map_err(|_| DigestError::Storage)?;
        if page.is_empty() {
            break;
        }
        let page_len = page.len();
        let next_id = page.last().expect("non-empty page").id.clone();
        if after_id
            .as_ref()
            .is_some_and(|previous| next_id <= *previous)
        {
            return Err(DigestError::Storage);
        }
        candidates.extend(page);
        if page_len < asrv_storage::MAX_SKILL_CANDIDATE_PAGE as usize {
            break;
        }
        after_id = Some(next_id);
    }
    Ok(candidates)
}

fn build_group_digest(
    storage: &dyn StorageBackend,
    scopes: &[LineageScope],
    projects: &[String],
    candidates: &[SkillCandidate],
    since: &str,
    generated_time: OffsetDateTime,
) -> Result<InsightGroupDigest, DigestError> {
    let group_id = skill_candidate_group_sha256(scopes);
    let since_time = parse_time(since)?;
    let mut completed = 0;
    let mut cancelled = 0;
    let mut unknown_events = 0;
    let mut unknown_outcomes = 0;
    let mut unknown_states = 0;
    let mut unknown_classes = 0;
    let mut by_class = BTreeMap::<Option<String>, (u64, u64)>::new();
    let mut task_histories = BTreeMap::<(String, String, i64), TaskHistory>::new();
    let mut task_transitions = BTreeMap::<(String, String, i64), Vec<TaskTransition>>::new();
    let mut unknown_task_id_rows = 0;
    let mut unknown_task_timestamp_rows = 0;
    let mut usage = BTreeMap::<(Option<String>, Option<String>), UsageAccumulator>::new();
    let mut unknown_usage_provider_rows = 0;
    let mut unknown_usage_model_rows = 0;
    let mut unknown_usage_timestamp_rows = 0;

    for project in projects {
        let (mut after, mut done) = (None, false);
        while !done {
            let rows;
            (rows, done) = kind_page(storage, project, &["task", "usage"], &mut after, MAX_PAGE)
                .map_err(|_| DigestError::Storage)?;
            for event in rows {
                let payload = serde_json::from_str::<Value>(&event.row).unwrap_or(Value::Null);
                if event.kind == "task" {
                    let event_name = payload
                        .get("event")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let state = payload
                        .get("state")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let class = payload
                        .get("class")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let at = payload
                        .get("at")
                        .and_then(Value::as_str)
                        .unwrap_or(&event.at);
                    let row_time = parse_time(at).ok();
                    let in_window = row_time
                        .as_ref()
                        .is_some_and(|at| *at >= since_time && *at <= generated_time);
                    if in_window {
                        if event_name.is_none() {
                            unknown_events += 1;
                        }
                        if state.is_none() {
                            unknown_states += 1;
                        }
                        if event_name.is_none() || state.is_none() {
                            unknown_outcomes += 1;
                        }
                        if class.is_none() {
                            unknown_classes += 1;
                        }
                        // Without a task ID, prior state cannot be reconstructed. Preserve
                        // the explicit terminal-event handling for these rows.
                        if event.task_id.is_none() {
                            match (event_name.as_deref(), state.as_deref()) {
                                (Some("approved"), Some("approved"))
                                | (Some("done"), Some("approved"))
                                | (Some("merged outside the hub"), Some("approved")) => {
                                    completed += 1;
                                    by_class.entry(class.clone()).or_default().0 += 1;
                                }
                                (Some("cancelled"), Some("cancelled")) => {
                                    cancelled += 1;
                                    by_class.entry(class.clone()).or_default().1 += 1;
                                }
                                _ => {}
                            }
                        }
                    } else if row_time.is_none() {
                        unknown_task_timestamp_rows += 1;
                        unknown_outcomes += 1;
                    }
                    // Task history uses every valid row so a future-dated event can still
                    // determine the latest state. Only the throughput window is bounded above.
                    if let Some(task_id) = event.task_id {
                        if let Some(at) = row_time {
                            task_transitions
                                .entry((
                                    event.project_id.clone(),
                                    event.machine_id.clone(),
                                    task_id,
                                ))
                                .or_default()
                                .push(TaskTransition {
                                    at,
                                    epoch: event.epoch.clone(),
                                    offset: event.offset,
                                    state: state.clone(),
                                    class: class.clone(),
                                });
                        }
                        let history = task_histories
                            .entry((event.project_id.clone(), event.machine_id.clone(), task_id))
                            .or_default();
                        if let Some(at) = row_time {
                            let key =
                                (at.unix_timestamp_nanos(), event.epoch.clone(), event.offset);
                            if history.latest_key.as_ref().is_none_or(|old| key > *old) {
                                history.latest_key = Some(key);
                                history.latest_at =
                                    Some(at.format(&Rfc3339).unwrap_or_else(|_| event.at.clone()));
                                history.latest_state = state;
                                history.latest_class = class;
                                history.latest_event = event_name;
                            }
                        } else {
                            history.unknown_timestamp = true;
                        }
                    } else {
                        unknown_task_id_rows += 1;
                    }
                } else if event.kind == "usage" {
                    let event_time = payload
                        .get("at")
                        .and_then(Value::as_str)
                        .unwrap_or(&event.at);
                    let Ok(event_at) = parse_time(event_time) else {
                        unknown_usage_timestamp_rows += 1;
                        continue;
                    };
                    if event_at < since_time || event_at > generated_time {
                        continue;
                    }
                    let provider = payload
                        .get("provider")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    let model = payload
                        .get("servedModel")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    if provider.is_none() {
                        unknown_usage_provider_rows += 1;
                    }
                    if model.is_none() {
                        unknown_usage_model_rows += 1;
                    }
                    let usage_row = payload.get("usage");
                    let input = token_value(usage_row, "inputTokens");
                    let output = token_value(usage_row, "outputTokens");
                    let total = token_value(usage_row, "totalTokens");
                    let bucket = usage.entry((provider, model)).or_default();
                    bucket.events += 1;
                    bucket.input.add(input);
                    bucket.output.add(output);
                    bucket.total.add(total);
                }
            }
        }
    }

    for (_, mut transitions) in task_transitions {
        transitions.sort_by(|left, right| {
            left.at
                .unix_timestamp_nanos()
                .cmp(&right.at.unix_timestamp_nanos())
                .then(left.epoch.cmp(&right.epoch))
                .then(left.offset.cmp(&right.offset))
        });
        let mut previous_state: Option<String> = None;
        for transition in transitions {
            let state_changed = transition.state.as_deref() != previous_state.as_deref();
            if state_changed && transition.at >= since_time && transition.at <= generated_time {
                match transition.state.as_deref() {
                    Some("approved") => {
                        completed += 1;
                        by_class.entry(transition.class.clone()).or_default().0 += 1;
                    }
                    Some("cancelled") => {
                        cancelled += 1;
                        by_class.entry(transition.class.clone()).or_default().1 += 1;
                    }
                    _ => {}
                }
            }
            if let Some(state) = transition.state {
                previous_state = Some(state);
            }
        }
    }

    let mut stalled_tasks = Vec::new();
    let mut unknown_current_task_states = unknown_task_id_rows;
    for ((project, machine_id, task_id), history) in task_histories {
        if history.unknown_timestamp {
            unknown_current_task_states += 1;
            continue;
        }
        let Some(state) = history.latest_state.as_deref() else {
            unknown_current_task_states += 1;
            continue;
        };
        let Some(last_updated_at) = history.latest_at else {
            unknown_current_task_states += 1;
            continue;
        };
        if state == "in_progress" && parse_time(&last_updated_at).is_ok_and(|at| at < since_time) {
            stalled_tasks.push(StalledTask {
                project,
                task_id,
                state: state.into(),
                class: history.latest_class,
                last_event: history.latest_event,
                last_updated_at,
                machine_id,
            });
        }
    }
    stalled_tasks.sort_by(|left, right| {
        left.last_updated_at
            .cmp(&right.last_updated_at)
            .then(left.project.cmp(&right.project))
            .then(left.task_id.cmp(&right.task_id))
            .then(left.machine_id.cmp(&right.machine_id))
    });

    let mut failure_clusters = candidates.iter().map(failure_cluster).collect::<Vec<_>>();
    failure_clusters.sort_by(|left, right| {
        right
            .occurrences
            .cmp(&left.occurrences)
            .then(left.candidate_id.cmp(&right.candidate_id))
    });
    failure_clusters.truncate(MAX_FAILURE_CLUSTERS);

    let mut consolidation_proposals = Vec::new();
    for project in projects {
        let mut after_id = 0;
        loop {
            let page = storage
                .list_proposals(&ProposalQuery {
                    target: ProposalTarget::Amem,
                    scope: project.clone(),
                    status: ProposalStatus::Pending,
                    after_id,
                    limit: asrv_storage::MAX_PROPOSAL_PAGE,
                })
                .map_err(|_| DigestError::Storage)?;
            consolidation_proposals.extend(page.items.into_iter().filter_map(|proposal| {
                (proposal.status == ProposalStatus::Pending
                    && proposal.draft.kind == ProposalKind::Consolidate)
                    .then(|| ConsolidationProposal {
                        id: proposal.id,
                        project: project.clone(),
                        created_at: proposal.draft.producer.created_at,
                        margin: None,
                    })
            }));
            let Some(next) = page.next_after_id else {
                break;
            };
            if next <= after_id {
                break;
            }
            after_id = next;
        }
    }
    consolidation_proposals.sort_by(|left, right| {
        left.created_at
            .cmp(&right.created_at)
            .then(left.project.cmp(&right.project))
            .then(left.id.cmp(&right.id))
    });

    let usage = usage
        .into_iter()
        .map(|((provider, served_model), counters)| ModelUsage {
            provider,
            served_model,
            events: counters.events,
            input_tokens: counters.input.value(),
            input_token_unknown_rows: counters.input.unknown,
            output_tokens: counters.output.value(),
            output_token_unknown_rows: counters.output.unknown,
            total_tokens: counters.total.value(),
            total_token_unknown_rows: counters.total.unknown,
            spend_usd: None,
            spend_status: "not_recorded".into(),
        })
        .collect();
    let by_class = by_class
        .into_iter()
        .map(|(class, (completed, cancelled))| ClassThroughput {
            class,
            completed,
            cancelled,
        })
        .collect();
    Ok(InsightGroupDigest {
        id: group_id,
        scopes: scopes.iter().map(LineageScope::key).collect(),
        projects: projects.to_vec(),
        throughput: Throughput {
            completed: (unknown_outcomes == 0).then_some(completed),
            known_completed: completed,
            cancelled: (unknown_outcomes == 0).then_some(cancelled),
            known_cancelled: cancelled,
            by_class,
        },
        unknown_metadata: UnknownMetadata {
            task_event_rows: unknown_events,
            task_state_rows: unknown_states,
            task_class_rows: unknown_classes,
            task_timestamp_rows: unknown_task_timestamp_rows,
            usage_provider_rows: unknown_usage_provider_rows,
            usage_model_rows: unknown_usage_model_rows,
            usage_timestamp_rows: unknown_usage_timestamp_rows,
        },
        usage,
        failure_clusters,
        consolidation_proposals,
        stalled_tasks,
        unknown_current_task_states,
    })
}

fn failure_cluster(candidate: &SkillCandidate) -> FailureCluster {
    let tasks = candidate
        .sources
        .iter()
        .filter_map(|source| {
            source
                .task
                .as_deref()
                .map(|task| (source.project.as_str(), task))
        })
        .collect::<BTreeSet<_>>();
    let prs = candidate
        .sources
        .iter()
        .filter_map(|source| source.pr.map(|pr| (source.project.as_str(), pr)))
        .collect::<BTreeSet<_>>();
    FailureCluster {
        candidate_id: candidate.id.clone(),
        kind: candidate.kind.as_str().into(),
        status: candidate.status.as_str().into(),
        occurrences: candidate.sources.len(),
        task_count: tasks.len(),
        pull_request_count: prs.len(),
        source_refs: candidate
            .sources
            .iter()
            .map(|source| source.reference.clone())
            .collect(),
    }
}

fn token_value(usage: Option<&Value>, field: &str) -> Option<u64> {
    usage?.get(field)?.as_u64()
}

fn parse_time(value: &str) -> Result<OffsetDateTime, DigestError> {
    OffsetDateTime::parse(value, &Rfc3339).map_err(|_| DigestError::InvalidTime)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DigestQuery {
    window: Option<String>,
}

pub(crate) async fn digest(
    State(state): State<Arc<crate::http::AppState>>,
    Extension(auth): Extension<crate::auth::Authenticated>,
    query: Result<Query<DigestQuery>, QueryRejection>,
) -> Response {
    if auth != crate::auth::Authenticated::Owner {
        return digest_error(
            StatusCode::FORBIDDEN,
            "owner_required",
            "The digest endpoint requires an owner bearer token.",
            "Use an owner bearer token and retry the request.",
        );
    }
    let Ok(Query(query)) = query else {
        return digest_error(
            StatusCode::BAD_REQUEST,
            "invalid_digest_query",
            "The digest query could not be parsed.",
            "Use only the supported window query, such as ?window=7d.",
        );
    };
    let window = query.window.as_deref().unwrap_or("7d");
    if window_seconds(window).is_none() {
        return digest_error(
            StatusCode::BAD_REQUEST,
            "invalid_digest_query",
            "The requested digest window is unsupported.",
            "Supply a positive interval in hours, days or weeks, up to 365 days.",
        );
    }
    let generated_time = OffsetDateTime::now_utc();
    let storage = Arc::clone(&state.storage);
    let data_dir = state.data_dir.clone();
    let window = window.to_owned();
    match tokio::task::spawn_blocking(move || {
        let groups = crate::lineage::load_groups(&data_dir).ok_or(DigestError::InvalidGroups)?;
        build_digest(storage.as_ref(), &groups, &window, generated_time)
    })
    .await
    {
        Ok(Ok(digest)) => Json(digest).into_response(),
        Ok(Err(DigestError::InvalidWindow)) => digest_error(
            StatusCode::BAD_REQUEST,
            "invalid_digest_query",
            "The requested digest window is unsupported.",
            "Supply a positive interval in hours, days or weeks, up to 365 days.",
        ),
        Ok(Err(DigestError::InvalidGroups)) => digest_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "invalid_insight_groups",
            "The configured insight groups could not be loaded.",
            "Correct insightGroups in config.json and retry.",
        ),
        Ok(Err(DigestError::Storage)) => digest_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "digest_unavailable",
            "A digest storage query failed.",
            "Check server storage health and retry.",
        ),
        _ => digest_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "digest_unavailable",
            "The digest operation could not complete.",
            "Check server health and retry.",
        ),
    }
}

fn digest_error(
    status: StatusCode,
    code: &'static str,
    cause: &'static str,
    next_step: &'static str,
) -> Response {
    (
        status,
        Json(json!({"error":code,"cause":cause,"nextStep":next_step})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use asrv_storage::{
        SkillCandidateKind, SkillCandidateProducer, SkillCandidateSource, SkillCandidateSourceKind,
        SkillCandidateStatus,
    };

    #[test]
    fn failure_cluster_counts_project_qualified_task_and_pr_support() {
        let source = |project: &str, reference: &str, episode: &str| SkillCandidateSource {
            kind: SkillCandidateSourceKind::Amem,
            reference: reference.into(),
            finding_id: None,
            project: project.into(),
            content_sha256: "a".repeat(64),
            episode_id: episode.into(),
            task: Some("task-41".into()),
            pr: Some(17),
        };
        let candidate = SkillCandidate {
            id: "b".repeat(64),
            origin: "model-derived".into(),
            producer: SkillCandidateProducer {
                provider: "fixture".into(),
                model: "fixture-model".into(),
                version: "1".into(),
                prompt_sha256: "c".repeat(64),
                created_at: 1,
            },
            group_scopes: Vec::new(),
            kind: SkillCandidateKind::Skill,
            draft: "candidate".into(),
            sources: vec![
                source("project-one", "mem:one", "episode-one"),
                source("project-one", "mem:two", "episode-two"),
                source("project-two", "mem:three", "episode-three"),
            ],
            privacy_tier: "private".into(),
            status: SkillCandidateStatus::Pending,
            stale: false,
            created_at: 1,
            decided_at: None,
        };

        let cluster = failure_cluster(&candidate);
        assert_eq!(cluster.task_count, 2);
        assert_eq!(cluster.pull_request_count, 2);
    }
}

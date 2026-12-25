//! `GET /v1/insights/routing`: what became of each routing choice in one
//! project, and the tokens its turn used. The outcomes are the rows that
//! `asrv export adec-dataset` writes.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use asrv_index::ScreenPolicy;
use asrv_storage::StorageBackend;
use axum::{
    Extension,
    extract::{Query, State, rejection::QueryRejection},
    response::Response,
};
use serde::Serialize;

use crate::{
    adec_dataset::{Label, all_outcomes, parse_event},
    auth::Authenticated,
    digest::Counter,
    http::AppState,
    ingest::screen_ahub,
    spec_insights::{ProjectQuery, respond},
};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RoutingInsights {
    project_id: String,
    unlabelled_routes: u64,
    groups: Vec<Group>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Group {
    policy_id: String,
    alias: String,
    effort: Option<String>,
    routes: u64,
    completed_first_pass: u64,
    completed_after_rework: u64,
    failed: u64,
    retried: u64,
    input_tokens: Tokens,
    output_tokens: Tokens,
    total_tokens: Tokens,
    spend_usd: Option<f64>,
    spend_status: &'static str,
}

/// `sum` is null while any route is unknown. `known_sum` covers the others.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Tokens {
    sum: Option<u64>,
    known_sum: u64,
    unknown_routes: u64,
}

impl From<Counter> for Tokens {
    fn from(counter: Counter) -> Self {
        Self {
            sum: counter.value(),
            known_sum: counter.sum,
            unknown_routes: counter.unknown,
        }
    }
}

#[derive(Default)]
struct Tally {
    // Indexed by `Label`.
    labels: [u64; 4],
    // Input, output and total tokens.
    tokens: [Counter; 3],
}

// ponytail: holds one project's whole route and usage history in memory, as
// the digest does. Page by turn once a project outgrows that.
fn build(
    storage: &dyn StorageBackend,
    project: String,
    policy: &ScreenPolicy,
) -> asrv_storage::Result<Option<RoutingInsights>> {
    let Some(outcomes) = all_outcomes(storage, &project, policy)? else {
        return Ok(None);
    };
    let mut turn_of = HashMap::<String, Option<_>>::new();
    let mut routes_in = HashMap::<_, u64>::new();
    let mut usage = HashMap::<_, [Counter; 3]>::new();
    for stored in storage.ahub_kind_rows(&project, &["route", "usage"])? {
        let row = parse_event(&stored, &project)?;
        let turn = row
            .turn_id
            .clone()
            .map(|turn| (stored.machine_id, stored.epoch, turn));
        if row.kind == "route" {
            if let Some(turn) = &turn {
                *routes_in.entry(turn.clone()).or_default() += 1;
            }
            let Some(id) = row.adec_id else {
                continue;
            };
            // An ID claimed twice names no single turn.
            turn_of
                .entry(id)
                .and_modify(|known| *known = None)
                .or_insert(turn);
        } else if let Some(turn) = turn {
            let measured = row
                .usage
                .as_ref()
                .filter(|_| screen_ahub(&row, policy).is_ok());
            let counters = usage.entry(turn).or_default();
            counters[0].add(measured.and_then(|u| u.input_tokens));
            counters[1].add(measured.and_then(|u| u.output_tokens));
            counters[2].add(measured.and_then(|u| u.total_tokens));
        }
    }
    let labelled: HashSet<&str> = outcomes.iter().map(|row| row.id()).collect();
    let unlabelled_routes = turn_of
        .keys()
        .filter(|id| !labelled.contains(id.as_str()))
        .count() as u64;
    let mut groups = BTreeMap::<_, Tally>::new();
    for outcome in &outcomes {
        // The usage of a turn that several routes share belongs to none of them.
        let used = turn_of
            .get(outcome.id())
            .and_then(Option::as_ref)
            .filter(|turn| routes_in.get(*turn) == Some(&1))
            .and_then(|turn| usage.get(turn));
        let tally = groups
            .entry((&outcome.policy_id, &outcome.alias, &outcome.effort))
            .or_default();
        tally.labels[outcome.outcome_label as usize] += 1;
        for (i, counter) in tally.tokens.iter_mut().enumerate() {
            counter.add(used.and_then(|used| used[i].value()));
        }
    }
    let groups = groups
        .into_iter()
        .map(|((policy_id, alias, effort), tally)| {
            let [input, output, total] = tally.tokens;
            Group {
                policy_id: policy_id.clone(),
                alias: alias.clone(),
                effort: effort.clone(),
                routes: tally.labels.iter().sum(),
                completed_first_pass: tally.labels[Label::CompletedFirstPass as usize],
                completed_after_rework: tally.labels[Label::CompletedAfterRework as usize],
                failed: tally.labels[Label::Failed as usize],
                retried: tally.labels[Label::Retried as usize],
                input_tokens: input.into(),
                output_tokens: output.into(),
                total_tokens: total.into(),
                spend_usd: None,
                spend_status: "not_recorded",
            }
        })
        .collect();
    Ok(Some(RoutingInsights {
        project_id: project,
        unlabelled_routes,
        groups,
    }))
}

pub(crate) async fn routing(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    query: Result<Query<ProjectQuery>, QueryRejection>,
) -> Response {
    respond(state, identity, query, build).await
}

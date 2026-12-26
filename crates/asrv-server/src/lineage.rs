use std::{
    collections::BTreeSet,
    fs::File,
    io::{self, Read},
    path::Path,
    sync::Arc,
};

use asrv_storage::{LineageLookup, LineageScope};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::json;

use crate::{auth::Authenticated, http::AppState};

const MAX_EXTRA_SCOPES: usize = 32;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LineageQuery {
    #[serde(rename = "ref")]
    reference: String,
    scopes: Option<String>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Config {
    #[serde(default)]
    insight_groups: Vec<Vec<String>>,
}

pub(crate) async fn get_lineage(
    State(state): State<Arc<AppState>>,
    Extension(auth): Extension<Authenticated>,
    query: Result<Query<LineageQuery>, QueryRejection>,
) -> Response {
    let invalid = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_lineage_query",
            "The lineage reference or scope parameter is invalid.",
            "Supply a canonical ref and, if needed, a JSON array of typed scope keys.",
        )
    };
    let Ok(Query(query)) = query else {
        return invalid();
    };
    if query.scopes.is_some() && auth != Authenticated::Owner {
        return error(
            StatusCode::FORBIDDEN,
            "lineage_scope_forbidden",
            "Extra lineage scopes require owner authentication.",
            "Use an owner bearer key or omit the scopes parameter.",
        );
    }
    if !asrv_index::lineage::valid_reference(&query.reference) {
        return invalid();
    }
    let extra = match query.scopes {
        None => Vec::new(),
        Some(value) if value.len() <= 64 * 1024 => {
            let Ok(keys) = serde_json::from_str::<Vec<String>>(&value) else {
                return invalid();
            };
            if keys.len() > MAX_EXTRA_SCOPES {
                return invalid();
            }
            let Some(scopes) = keys.iter().map(|key| LineageScope::parse(key)).collect() else {
                return invalid();
            };
            scopes
        }
        Some(_) => return invalid(),
    };
    let result = tokio::task::spawn_blocking(move || {
        let groups = load_groups(&state.data_dir).ok_or("invalid_insight_groups")?;
        state
            .storage
            .lineage(&query.reference, &groups, &extra)
            .map_err(|_| "lineage_unavailable")
    })
    .await;
    match result {
        Ok(Ok(LineageLookup::Found(graph))) => Json(graph).into_response(),
        Ok(Ok(LineageLookup::Missing)) => error(
            StatusCode::NOT_FOUND,
            "lineage_ref_missing",
            "No indexed lineage node has that reference.",
            "Check the reference or push the source again.",
        ),
        Ok(Ok(LineageLookup::Ambiguous)) => error(
            StatusCode::CONFLICT,
            "lineage_ref_ambiguous",
            "The reference identifies nodes in more than one scope.",
            "Use a unique reference from the desired source.",
        ),
        Ok(Err("invalid_insight_groups")) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "invalid_insight_groups",
            "The lineage scope configuration could not be loaded.",
            "Check insightGroups in the server config.json.",
        ),
        _ => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "lineage_unavailable",
            "The lineage index could not be read.",
            "Check server storage health and retry.",
        ),
    }
}

/// Read one caller's section of `config.json`. A missing file is the default section and
/// `None` is an unreadable or invalid one.
pub(crate) fn load_section<T: Default + serde::de::DeserializeOwned>(data_dir: &Path) -> Option<T> {
    const MAX_CONFIG_BYTES: usize = 1024 * 1024;
    let file = match File::open(data_dir.join("config.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Some(T::default()),
        Err(_) => return None,
    };
    let mut bytes = Vec::new();
    file.take((MAX_CONFIG_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

pub(crate) fn load_groups(data_dir: &Path) -> Option<Vec<BTreeSet<LineageScope>>> {
    load_section::<Config>(data_dir)?
        .insight_groups
        .iter()
        .map(|group| group.iter().map(|key| LineageScope::parse(key)).collect())
        .collect()
}

fn error(
    status: StatusCode,
    code: &'static str,
    cause: &'static str,
    next: &'static str,
) -> Response {
    (
        status,
        Json(json!({"error": code, "cause": cause, "nextStep": next})),
    )
        .into_response()
}

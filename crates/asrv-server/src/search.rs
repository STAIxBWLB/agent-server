use std::{sync::Arc, time::Duration};

use asrv_index::{ScreenItem, ScreenOutcome, fuse_rrf, screen_item};
use asrv_providers::{EmbedItem, EmbeddingInput};
use asrv_storage::{ItemScope, SearchFilter, SearchHit};
use axum::{
    Json,
    extract::{Path, Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::{
    http::AppState,
    ingest::{WirePrivacy, valid_id, valid_project_id},
};

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchScope {
    Amem,
    Vmem,
    #[default]
    All,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    #[default]
    Hybrid,
    Lexical,
    Semantic,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SearchRequest {
    pub query: String,
    #[serde(default)]
    pub scope: SearchScope,
    #[serde(default)]
    pub mode: SearchMode,
    pub project_id: Option<String>,
    pub vault_id: Option<String>,
    pub limit: Option<usize>,
    pub privacy_tier: Option<WirePrivacy>,
}

async fn query_vector(
    state: &AppState,
    input: &SearchRequest,
) -> Option<(String, String, Vec<f32>)> {
    let storage = Arc::clone(&state.storage);
    let data_dir = state.data_dir.clone();
    let load_config = state.load_embedding_config;
    let (provider, stage) = tokio::task::spawn_blocking(move || {
        let stage = storage.active_embedding_stage().ok()??;
        let provider = load_config(&data_dir)
            .ok()?
            .provider(&stage.provider)
            .ok()?;
        if provider.namespace().id() != stage.namespace_id || provider.on_prem() != stage.on_prem {
            return None;
        }
        Some((provider, stage))
    })
    .await
    .ok()??;
    let item = EmbeddingInput {
        text: &input.query,
        privacy_tier: input.privacy_tier.unwrap_or(WirePrivacy::Private).into(),
    };
    let outcome = tokio::time::timeout(Duration::from_secs(3), provider.embed(&[item]))
        .await
        .ok()?
        .ok()?;
    if outcome.upstream_model != stage.upstream_model {
        return None;
    }
    let EmbedItem::Written(vector) = outcome.items.into_iter().next()? else {
        return None;
    };
    let namespace = provider.namespace();
    Some((
        namespace.model.to_owned(),
        namespace.version.to_owned(),
        vector,
    ))
}

pub(crate) async fn search(
    State(state): State<Arc<AppState>>,
    input: Result<Json<SearchRequest>, JsonRejection>,
) -> Response {
    let Ok(Json(input)) = input else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_search"})),
        )
            .into_response();
    };
    let limit = input.limit.unwrap_or(20);
    if input.query.trim().is_empty()
        || input.query.len() > 4096
        || !(1..=100).contains(&limit)
        || input
            .project_id
            .as_deref()
            .is_some_and(|value| !valid_project_id(value))
        || input
            .vault_id
            .as_deref()
            .is_some_and(|value| !valid_id(value))
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_search"})),
        )
            .into_response();
    }
    let lexical_only = matches!(input.mode, SearchMode::Lexical);
    let policy = state.screen_policy.read().await;
    let screened = matches!(
        screen_item(
            ScreenItem {
                text: &[&input.query],
                paths: &[]
            },
            &policy
        ),
        ScreenOutcome::Accepted(_)
    );
    drop(policy);
    let vector = if lexical_only || !screened {
        None
    } else {
        query_vector(&state, &input).await
    };
    let degraded = (!lexical_only && vector.is_none()).then_some("embedding_unavailable");
    let response = tokio::task::spawn_blocking(move || {
        let filter = SearchFilter {
            scope: match input.scope {
                SearchScope::Amem => Some(ItemScope::Amem),
                SearchScope::Vmem => Some(ItemScope::Vmem),
                SearchScope::All => None,
            },
            project_id: input.project_id.as_deref(),
            vault_id: input.vault_id.as_deref(),
        };
        let lexical = if matches!(input.mode, SearchMode::Semantic) && vector.is_some() {
            Vec::new()
        } else {
            state.storage.lexical_search(&input.query, filter, limit)?
        };
        let semantic = match vector {
            Some((model, version, vector)) => state.storage.vector_search(
                &asrv_storage::EmbeddingNamespace {
                    model: &model,
                    version: &version,
                    dimensions: vector.len(),
                },
                &vector,
                filter,
                limit,
            )?,
            None => Vec::new(),
        };
        let mut hits = Vec::new();
        let mut append = |hit: &SearchHit,
                          score: f64,
                          semantic_score: Option<f64>,
                          lexical_score: Option<f64>|
         -> asrv_storage::Result<()> {
            let Some(details) = state
                .storage
                .search_details(&hit.key, &hit.content_sha256)?
            else {
                return Ok(());
            };
            let mut row = json!({
                "origin":"raw",
                "machineId":details.machine_id,
                "contentSha256":hit.content_sha256,
                "snippet":details.snippet,
                "score":score,
                "scores":{"lexical":lexical_score,"semantic":semantic_score},
            });
            match hit.key.scope {
                ItemScope::Amem => {
                    row["projectId"] = json!(hit.key.scope_id);
                    row["entryId"] = json!(hit.key.item_id);
                }
                ItemScope::Vmem => {
                    row["vaultId"] = json!(hit.key.scope_id);
                    row["stem"] = json!(hit.key.item_id);
                    row["sha256"] = json!(hit.content_sha256);
                }
            }
            hits.push(row);
            Ok(())
        };
        if lexical_only || degraded.is_some() {
            for hit in &lexical {
                append(hit, hit.score, None, Some(hit.score))?;
            }
        } else if matches!(input.mode, SearchMode::Semantic) {
            for hit in &semantic {
                append(hit, hit.score, Some(hit.score), None)?;
            }
        } else {
            for hit in fuse_rrf(&lexical, &semantic).into_iter().take(limit) {
                let lex = hit.lexical_rank.map(|rank| &lexical[rank - 1]);
                let sem = hit.vector_rank.map(|rank| &semantic[rank - 1]);
                if let Some(source) = lex.or(sem) {
                    append(
                        source,
                        hit.score,
                        sem.map(|hit| hit.score),
                        lex.map(|hit| hit.score),
                    )?;
                }
            }
        }
        let mut result = json!({"hits":hits});
        if let Some(reason) = degraded {
            result["degraded"] = json!(reason);
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(result)
    })
    .await;
    match response {
        Ok(Ok(result)) => Json(result).into_response(),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"storage_unavailable"})),
        )
            .into_response(),
    }
}

#[derive(Deserialize)]
pub(crate) struct DeltaQuery {
    namespace: String,
    #[serde(default)]
    since: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaResponse {
    pub next_cursor: i64,
    pub items: Vec<DeltaItem>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaItem {
    pub stem: String,
    pub expected_sha: String,
    pub model: String,
    pub version: String,
    pub dimensions: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub producer: Option<DeltaProducer>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    pub vector_float32_base64: String,
}

#[derive(Deserialize, Serialize)]
pub struct DeltaProducer {
    pub skill: String,
    pub model: String,
    pub version: String,
}

pub(crate) async fn delta(
    State(state): State<Arc<AppState>>,
    Path(vault): Path<String>,
    Query(query): Query<DeltaQuery>,
) -> Response {
    if !valid_id(&vault)
        || query.namespace.len() != 64
        || !query.namespace.bytes().all(|b| b.is_ascii_hexdigit())
        || query.since < 0
    {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":"invalid_delta_scope"})),
        )
            .into_response();
    }
    let response = tokio::task::spawn_blocking(move || {
        let rows = state
            .storage
            .enrichment_delta(&vault, &query.namespace, query.since, 100)?;
        let next_cursor = rows.last().map_or(query.since, |row| row.cursor);
        let items = rows
            .into_iter()
            .map(|row| {
                Ok::<_, crate::ServerError>(DeltaItem {
                    stem: row.stem,
                    expected_sha: row.expected_sha,
                    model: row.model,
                    version: row.version.clone(),
                    dimensions: row.dimensions,
                    producer: row.upstream_model.map(|model| DeltaProducer {
                        skill: "asrv-embedding".into(),
                        model,
                        version: row.version,
                    }),
                    created_at: row
                        .created_at
                        .map(crate::enrichment::creation_timestamp)
                        .transpose()?,
                    vector_float32_base64: STANDARD.encode(row.bytes),
                })
            })
            .collect::<Result<_, _>>()?;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(DeltaResponse { next_cursor, items })
    })
    .await;
    match response {
        Ok(Ok(result)) => Json(result).into_response(),
        _ => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"storage_unavailable"})),
        )
            .into_response(),
    }
}

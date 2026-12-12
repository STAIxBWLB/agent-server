pub(crate) mod amem_hygiene;
pub(crate) mod distill_session;
pub(crate) mod skill_candidates;
#[allow(dead_code)] // T4a-3 consumes this internal deterministic handoff.
pub(crate) mod skill_miner;
pub(crate) mod vmem_enrich;

use time::{OffsetDateTime, format_description::well_known::Rfc3339};

pub(crate) fn creation_timestamp(now: i64) -> Result<String, crate::ServerError> {
    let time = OffsetDateTime::from_unix_timestamp(now).map_err(|_| crate::ServerError::Clock)?;
    let utc = time
        .format(&Rfc3339)
        .map_err(|_| crate::ServerError::Clock)?;
    let seconds = utc.strip_suffix('Z').ok_or(crate::ServerError::Clock)?;
    Ok(format!("{seconds}.000Z"))
}

pub(crate) fn batch_status(
    data_dir: &std::path::Path,
    storage: &dyn asrv_storage::StorageBackend,
    now: i64,
) -> asrv_storage::Result<serde_json::Value> {
    use serde_json::json;
    let config = match asrv_providers::LlmConfig::load(data_dir) {
        Ok(config) => config,
        Err(error) => {
            return Ok(json!({
                "state": "misconfigured", "cause": error.to_string(),
                "next": "Check batchProvider and llmProviders in config.json."
            }));
        }
    };
    let Some((provider, cap)) = config.batch_budget() else {
        return Ok(json!({"state": "disabled"}));
    };
    let used_tokens = storage.llm_tokens_for_month(provider, now)?;
    Ok(json!({
        "state": if used_tokens >= cap { "stopped" } else { "active" },
        "provider": provider, "usedTokens": used_tokens, "cap": cap
    }))
}

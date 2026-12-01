use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use asrv_providers::{EmbeddingConfig, EmbeddingInput};
use asrv_storage::{
    EmbeddingOutcome, EmbeddingResult, EmbeddingStage, JobLease, SqliteStorageBackend,
    StorageBackend,
};

use crate::{ServerError, unix_seconds};

const BATCH_SIZE: u32 = 16;

pub fn stage_embedding(data_dir: &Path, provider_name: &str) -> Result<(String, i64), ServerError> {
    let provider = EmbeddingConfig::load(data_dir)?.provider(provider_name)?;
    let stage = EmbeddingStage::new(
        provider_name.to_owned(),
        &provider.namespace(),
        provider.on_prem(),
    );
    let storage = SqliteStorageBackend::open(data_dir).map_err(|_| ServerError::Storage)?;
    let job_id = storage
        .stage_embedding(&stage, unix_seconds()?)
        .map_err(|_| ServerError::EmbeddingStage)?;
    Ok((stage.namespace_id, job_id))
}

pub async fn run_embed_batch(
    storage: Arc<dyn StorageBackend>,
    data_dir: PathBuf,
    lease: JobLease,
) -> Result<(), ServerError> {
    let read_storage = Arc::clone(&storage);
    let job_id = lease.id;
    let (candidates, provider) = tokio::task::spawn_blocking(move || {
        let stage = read_storage
            .embedding_stage(job_id)
            .map_err(|_| ServerError::Storage)?
            .ok_or(ServerError::EmbeddingStage)?;
        let provider = EmbeddingConfig::load(&data_dir)?.provider(&stage.provider)?;
        if provider.namespace().id() != stage.namespace_id || provider.on_prem() != stage.on_prem {
            return Err(ServerError::EmbeddingStage);
        }
        let candidates = read_storage
            .embedding_candidates(&stage, BATCH_SIZE)
            .map_err(|_| ServerError::Storage)?;
        Ok((candidates, provider))
    })
    .await
    .map_err(|_| ServerError::Storage)??;
    let input = candidates
        .iter()
        .map(|item| EmbeddingInput {
            text: &item.body,
            privacy_tier: item.privacy_tier,
        })
        .collect::<Vec<_>>();
    let outcome = provider.embed(&input).await?;
    tokio::task::spawn_blocking(move || {
        let results = candidates
            .iter()
            .zip(&outcome.vectors)
            .map(|(item, values)| {
                let outcome = match values {
                    Some(values) => EmbeddingOutcome::Written {
                        values,
                        upstream_model: outcome
                            .upstream_model
                            .as_deref()
                            .ok_or(ServerError::EmbeddingStage)?,
                    },
                    None => EmbeddingOutcome::SkippedOffPrem,
                };
                Ok(EmbeddingResult { item, outcome })
            })
            .collect::<Result<Vec<_>, ServerError>>()?;
        storage
            .finish_embedding_batch(&lease, &provider.namespace(), &results, unix_seconds()?)
            .map_err(|_| ServerError::EmbeddingStage)
    })
    .await
    .map_err(|_| ServerError::Storage)?
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use asrv_storage::{IndexItem, ItemKey, ItemScope, PrivacyTier, SearchFilter};
    use axum::{Json, Router, routing::post};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn off_prem_worker_skips_restricted_rows_and_switches_only_after_coverage() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&requests);
        let spy = tokio::spawn(async move {
            axum::serve(listener, Router::new().route("/v1/embeddings", post(move |Json(body): Json<Value>| {
                let seen = Arc::clone(&seen);
                async move {
                    seen.fetch_add(1, Ordering::Relaxed);
                    assert_eq!(body["input"], json!(["eligible text"]));
                    Json(json!({ "model": "resolved-embedding-2", "data": [{"index": 0, "embedding": [3.0, 4.0]}] }))
                }
            }))).await.unwrap();
        });
        let data = tempfile::tempdir().unwrap();
        let write_config = |key_file: Option<&Path>, version: &str| {
            let mut config = json!({
                "embeddingProviders": { "offprem": {
                    "endpoint": format!("http://{address}/v1"),
                    "model": "embedding-2", "version": version, "dimensions": 2, "onPrem": false
                }}
            });
            if let Some(key_file) = key_file {
                config["embeddingProviders"]["offprem"]["keyFile"] = json!(key_file);
            }
            std::fs::write(data.path().join("config.json"), config.to_string()).unwrap();
        };
        write_config(Some(&data.path().join("missing-key")), "1");
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(data.path()).unwrap());
        let key = |id: &str| ItemKey {
            scope: ItemScope::Amem,
            scope_id: "project".into(),
            item_id: id.into(),
        };
        let private = key("private");
        let pii = key("pii");
        let eligible = key("eligible");
        let sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let item = |key, privacy_tier, body| IndexItem {
            key,
            machine_id: "machine",
            session_id: Some("session"),
            content_sha256: sha,
            privacy_tier,
            body,
        };
        storage
            .upsert_items(&[
                item(&private, PrivacyTier::Private, "private text"),
                item(&pii, PrivacyTier::Pii, "pii text"),
            ])
            .unwrap();
        let (id, job_id) = stage_embedding(data.path(), "offprem").unwrap();
        let stage = storage.embedding_stage(job_id).unwrap().unwrap();
        let run_once = || async {
            let lease = storage
                .lease_next_job(unix_seconds().unwrap(), std::time::Duration::from_secs(30))
                .unwrap()
                .unwrap();
            run_embed_batch(Arc::clone(&storage), data.path().to_path_buf(), lease)
                .await
                .unwrap();
        };

        assert!(storage.switch_embedding(&id).is_err());
        run_once().await;
        assert_eq!(requests.load(Ordering::Relaxed), 0);
        assert!(storage.embedding_candidates(&stage, 16).unwrap().is_empty());

        storage
            .upsert_items(&[item(&eligible, PrivacyTier::Standard, "eligible text")])
            .unwrap();
        assert!(storage.switch_embedding(&id).is_err());
        assert_eq!(storage.active_embedding_namespace().unwrap(), None);
        write_config(None, "1");
        assert_eq!(
            stage_embedding(data.path(), "offprem").unwrap(),
            (id.clone(), job_id)
        );
        run_once().await;
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        storage.switch_embedding(&id).unwrap();
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(id.as_str())
        );

        let provider = EmbeddingConfig::load(data.path())
            .unwrap()
            .provider("offprem")
            .unwrap();
        let results = storage
            .vector_search(
                &provider.namespace(),
                &[0.6, 0.8],
                SearchFilter::default(),
                16,
            )
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].key, eligible);
        assert_eq!(
            storage
                .embedding_stage(job_id)
                .unwrap()
                .unwrap()
                .upstream_model
                .as_deref(),
            Some("resolved-embedding-2")
        );
        assert!(stage_embedding(data.path(), "offprem").is_err());
        write_config(None, "2");
        let (next_id, _) = stage_embedding(data.path(), "offprem").unwrap();
        assert_ne!(id, next_id);
        assert!(storage.switch_embedding(&next_id).is_err());
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(id.as_str())
        );
        run_once().await;
        assert_eq!(requests.load(Ordering::Relaxed), 2);
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(id.as_str())
        );
        storage.switch_embedding(&next_id).unwrap();
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(next_id.as_str())
        );

        spy.abort();
        let _ = spy.await;
    }
}

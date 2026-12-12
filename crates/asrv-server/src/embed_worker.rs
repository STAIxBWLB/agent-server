use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use asrv_providers::{EmbedItem, EmbeddingConfig, EmbeddingInput, ItemFailure, ProviderError};
use asrv_storage::{
    EmbeddingItemFailure, EmbeddingOutcome, EmbeddingProgress, EmbeddingResult, EmbeddingStage,
    EmbeddingStageError, EmbeddingSwitchError, JobErrorClass, JobLease, StorageBackend,
};

use crate::{ServerError, unix_seconds};

// ponytail: one worker batch serves up to 16 items with a 20-second aggregate
// deadline and a 10-second HTTP deadline per request. Slow providers need
// smaller inputs or a separately tuned worker before raising these bounds.
pub(crate) const BATCH_SIZE: u32 = 16;

pub fn stage_embedding(
    data_dir: &Path,
    provider_name: &str,
) -> Result<(String, i64, EmbeddingProgress), ServerError> {
    stage_with_config(data_dir, provider_name, EmbeddingConfig::load(data_dir)?)
}

fn stage_with_config(
    data_dir: &Path,
    provider_name: &str,
    config: EmbeddingConfig,
) -> Result<(String, i64, EmbeddingProgress), ServerError> {
    let provider = config.provider(provider_name)?;
    let stage = EmbeddingStage::new(
        provider_name.to_owned(),
        &provider.namespace(),
        provider.on_prem(),
    );
    let storage = crate::storage_config::open_existing(data_dir)?;
    let job_id = storage
        .stage_embedding(&stage, unix_seconds()?)
        .map_err(stage_error)?;
    let progress = storage
        .embedding_progress(&stage.namespace_id)
        .map_err(|_| ServerError::Storage)?;
    Ok((stage.namespace_id, job_id, progress))
}

pub fn switch_embedding(
    data_dir: &Path,
    namespace: &str,
) -> Result<EmbeddingProgress, ServerError> {
    crate::storage_config::open_existing(data_dir)?
        .switch_embedding(namespace)
        .map_err(|error| match error.downcast::<EmbeddingSwitchError>() {
            Ok(refusal) => ServerError::EmbeddingSwitchCause(*refusal),
            Err(_) => ServerError::Storage,
        })
}

/// Coverage of every staged embedding namespace, for `asrv index status`.
pub fn embedding_coverage(
    data_dir: &Path,
) -> Result<Vec<asrv_storage::NamespaceCoverage>, ServerError> {
    crate::storage_config::open_existing(data_dir)?
        .embedding_coverage()
        .map_err(|_| ServerError::Storage)
}

pub async fn run_embed_batch(
    storage: Arc<dyn StorageBackend>,
    data_dir: PathBuf,
    lease: JobLease,
) -> Result<asrv_storage::JobFinish, ServerError> {
    run_with_config_loader(storage, data_dir, lease, EmbeddingConfig::load).await
}

async fn run_with_config_loader(
    storage: Arc<dyn StorageBackend>,
    data_dir: PathBuf,
    lease: JobLease,
    load_config: fn(&Path) -> Result<EmbeddingConfig, ProviderError>,
) -> Result<asrv_storage::JobFinish, ServerError> {
    let read_storage = Arc::clone(&storage);
    let job_id = lease.id;
    let (candidates, provider) = tokio::task::spawn_blocking(move || {
        let stage = read_storage
            .embedding_stage(job_id)
            .map_err(|_| ServerError::Storage)?
            .ok_or(ServerError::EmbeddingStage)?;
        let provider = load_config(&data_dir)?.provider(&stage.provider)?;
        if provider.namespace().id() != stage.namespace_id || provider.on_prem() != stage.on_prem {
            return Err(ServerError::EmbeddingStageConfigMismatch);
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
    let outcome = tokio::time::timeout(Duration::from_secs(20), provider.embed(&input))
        .await
        .map_err(|_| ProviderError::Request)??;
    tokio::task::spawn_blocking(move || {
        let results = candidates
            .iter()
            .zip(&outcome.items)
            .map(|(item, result)| {
                let outcome = match result {
                    EmbedItem::Written(values) => EmbeddingOutcome::Written {
                        values,
                        upstream_model: outcome
                            .upstream_model
                            .as_deref()
                            .ok_or(ServerError::EmbeddingStage)?,
                    },
                    EmbedItem::SkippedOffPrem => EmbeddingOutcome::SkippedOffPrem,
                    EmbedItem::Failed(reason) => EmbeddingOutcome::Failed {
                        reason: match reason {
                            ItemFailure::EmptyInput => EmbeddingItemFailure::EmptyInput,
                            ItemFailure::InputRejected => EmbeddingItemFailure::InputRejected,
                            ItemFailure::InvalidVector => EmbeddingItemFailure::InvalidVector,
                        },
                        upstream_model: match reason {
                            ItemFailure::InvalidVector => outcome.upstream_model.as_deref(),
                            _ => None,
                        },
                    },
                };
                Ok(EmbeddingResult { item, outcome })
            })
            .collect::<Result<Vec<_>, ServerError>>()?;
        storage
            .finish_embedding_batch(&lease, &provider.namespace(), &results, unix_seconds()?)
            .map_err(stage_error)
    })
    .await
    .map_err(|_| ServerError::Storage)?
}

fn stage_error(error: Box<dyn std::error::Error + Send + Sync>) -> ServerError {
    match error.downcast::<EmbeddingStageError>() {
        Ok(cause) => (*cause).into(),
        #[cfg(feature = "postgres")]
        Err(error) => match error.downcast::<asrv_storage::StorageError>() {
            Ok(cause) => ServerError::PostgresStorage(*cause),
            Err(_) => ServerError::Storage,
        },
        #[cfg(not(feature = "postgres"))]
        Err(_) => ServerError::Storage,
    }
}

pub fn failure_class(error: &ServerError) -> JobErrorClass {
    match error {
        ServerError::EmbeddingStageConfigMismatch
        | ServerError::EmbeddingProvider(ProviderError::Config(_) | ProviderError::Credential) => {
            JobErrorClass::EmbeddingConfig
        }
        ServerError::EmbeddingProvider(
            ProviderError::Client(_) | ProviderError::InputRejected(_),
        ) => JobErrorClass::EmbeddingClient,
        ServerError::EmbeddingStageCause(EmbeddingStageError::UpstreamModelChanged)
        | ServerError::EmbeddingProvider(ProviderError::Response) => {
            JobErrorClass::EmbeddingResponse
        }
        _ => JobErrorClass::EmbeddingTransient,
    }
}

#[cfg(test)]
mod tests {
    use asrv_storage::SqliteStorageBackend;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use asrv_storage::{IndexItem, ItemKey, ItemScope, PrivacyTier, SearchFilter};
    use axum::{Json, Router, routing::post};
    use serde_json::{Value, json};
    use tokio::net::TcpListener;

    use super::*;

    fn load_test_config(data_dir: &Path) -> Result<EmbeddingConfig, ProviderError> {
        let bytes = std::fs::read(data_dir.join("config.json")).unwrap();
        Ok(serde_json::from_slice(&bytes).unwrap())
    }

    fn stage_test(
        data_dir: &Path,
        provider: &str,
    ) -> Result<(String, i64, EmbeddingProgress), ServerError> {
        stage_with_config(data_dir, provider, load_test_config(data_dir)?)
    }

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
        let (id, job_id, initial) = stage_test(data.path(), "offprem").unwrap();
        assert_eq!(initial, EmbeddingProgress::default());
        let stage = storage.embedding_stage(job_id).unwrap().unwrap();
        let run_once = || async {
            let lease = storage
                .lease_next_job(unix_seconds().unwrap(), std::time::Duration::from_secs(30))
                .unwrap()
                .unwrap();
            run_with_config_loader(
                Arc::clone(&storage),
                data.path().to_path_buf(),
                lease,
                load_test_config,
            )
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
        let (resumed_id, resumed_job, resumed) = stage_test(data.path(), "offprem").unwrap();
        assert_eq!((resumed_id, resumed_job), (id.clone(), job_id));
        assert_eq!(resumed.skipped, 2);
        run_once().await;
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        storage.switch_embedding(&id).unwrap();
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(id.as_str())
        );

        let provider = load_test_config(data.path())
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
        let refusal = stage_test(data.path(), "offprem").unwrap_err();
        assert!(matches!(
            refusal,
            ServerError::EmbeddingStageCause(EmbeddingStageError::ActiveNamespace)
        ));
        assert!(
            refusal
                .to_string()
                .contains("other than the active namespace")
        );
        write_config(None, "2");
        let (next_id, _, _) = stage_test(data.path(), "offprem").unwrap();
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
    #[tokio::test]
    async fn rejected_and_invalid_vectors_do_not_block_rebuild_coverage() {
        use axum::{http::StatusCode, response::IntoResponse};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let repaired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let upstream_repaired = Arc::clone(&repaired);
        let app = Router::new().route(
            "/v1/embeddings",
            post(move |Json(body): Json<Value>| {
                let repaired = upstream_repaired.load(Ordering::Relaxed);
                async move {
                    let inputs = body["input"].as_array().unwrap();
                    if repaired {
                        let data = inputs.iter().enumerate().map(|(index, _)| {
                        json!({ "index": index, "embedding": [1.0, 0.0, 0.0] })
                    }).collect::<Vec<_>>();
                        return Json(json!({ "model": "resolved-2", "data": data }))
                            .into_response();
                    }
                    assert!(inputs.iter().all(|text| text != ""));
                    if inputs.iter().any(|text| text == "server-error") {
                        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    if inputs.iter().any(|text| text == "rejected") {
                        return StatusCode::PAYLOAD_TOO_LARGE.into_response();
                    }
                    let data = inputs
                        .iter()
                        .enumerate()
                        .map(|(index, text)| {
                            let values = if text == "zero" {
                                [0.0, 0.0]
                            } else {
                                [1.0, 0.0]
                            };
                            json!({ "index": index, "embedding": values })
                        })
                        .collect::<Vec<_>>();
                    Json(json!({ "model": "resolved-2", "data": data })).into_response()
                }
            }),
        );
        let spy = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let data = tempfile::tempdir().unwrap();
        std::fs::write(
            data.path().join("config.json"),
            json!({
                "embeddingProviders": { "test": {
                    "endpoint": format!("http://{address}/v1"),
                    "model": "example-2", "version": "1", "dimensions": 2, "onPrem": true,
                }}
            })
            .to_string(),
        )
        .unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(data.path()).unwrap());
        let rows = ["rejected", "server-error", "zero", "good", ""].map(|text| {
            (
                ItemKey {
                    scope: ItemScope::Amem,
                    scope_id: "project".into(),
                    item_id: format!("entry-{text}"),
                },
                text,
            )
        });
        let items = rows
            .iter()
            .map(|(key, body)| IndexItem {
                key,
                session_id: Some("session"),
                machine_id: "machine",
                privacy_tier: PrivacyTier::Standard,
                content_sha256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                body,
            })
            .collect::<Vec<_>>();
        storage.upsert_items(&items).unwrap();
        let (namespace, _, _) = stage_test(data.path(), "test").unwrap();
        let lease = storage
            .lease_next_job(unix_seconds().unwrap(), Duration::from_secs(30))
            .unwrap()
            .unwrap();
        run_with_config_loader(
            Arc::clone(&storage),
            data.path().to_path_buf(),
            lease,
            load_test_config,
        )
        .await
        .unwrap();
        assert!(storage.list_dead_letter_jobs(5).unwrap().is_empty());
        let progress = storage.switch_embedding(&namespace).unwrap();
        assert_eq!(
            (progress.written, progress.failed, progress.skipped),
            (1, 4, 0)
        );

        let provider = load_test_config(data.path())
            .unwrap()
            .provider("test")
            .unwrap();
        let hits = storage
            .vector_search(
                &provider.namespace(),
                &[1.0, 0.0],
                SearchFilter::default(),
                10,
            )
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].key.item_id, "entry-good");
        // The same provider always returns two-dimensional vectors. A
        // three-dimensional staging namespace therefore has no usable vectors.
        let config_path = data.path().join("config.json");
        let mut config: Value =
            serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
        config["embeddingProviders"]["test"]["dimensions"] = json!(3);
        std::fs::write(config_path, config.to_string()).unwrap();
        let (invalid_namespace, _, _) = stage_test(data.path(), "test").unwrap();
        let lease = storage
            .lease_next_job(unix_seconds().unwrap(), Duration::from_secs(30))
            .unwrap()
            .unwrap();
        run_with_config_loader(
            Arc::clone(&storage),
            data.path().to_path_buf(),
            lease,
            load_test_config,
        )
        .await
        .unwrap();
        let error = storage.switch_embedding(&invalid_namespace).unwrap_err();
        let error = error
            .downcast::<asrv_storage::EmbeddingSwitchError>()
            .unwrap();
        assert_eq!(
            error.reason,
            "embedding namespace has no current written vectors"
        );
        assert_eq!(
            (
                error.progress.written,
                error.progress.failed,
                error.progress.skipped
            ),
            (0, 5, 0)
        );
        assert_eq!(error.progress.upstream_model.as_deref(), Some("resolved-2"));
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(namespace.as_str())
        );
        repaired.store(true, Ordering::Relaxed);
        let (retry_namespace, _, retry_progress) = stage_test(data.path(), "test").unwrap();
        assert_eq!(retry_namespace, invalid_namespace);
        assert_eq!(retry_progress.failed, 0);
        let lease = storage
            .lease_next_job(unix_seconds().unwrap(), Duration::from_secs(30))
            .unwrap()
            .unwrap();
        run_with_config_loader(
            Arc::clone(&storage),
            data.path().to_path_buf(),
            lease,
            load_test_config,
        )
        .await
        .unwrap();
        let progress = storage.switch_embedding(&retry_namespace).unwrap();
        assert_eq!(
            (progress.written, progress.failed, progress.skipped),
            (4, 1, 0)
        );
        assert_eq!(
            storage.active_embedding_namespace().unwrap().as_deref(),
            Some(retry_namespace.as_str())
        );
        spy.abort();
        let _ = spy.await;
    }

    #[test]
    fn terminal_job_errors_preserve_their_classes_without_retries() {
        let data = tempfile::tempdir().unwrap();
        let storage = SqliteStorageBackend::open(data.path()).unwrap();
        for (label, error, expected) in [
            (
                "config",
                ProviderError::Config("requested provider is not configured"),
                JobErrorClass::EmbeddingConfig,
            ),
            (
                "client",
                ProviderError::Client(reqwest::StatusCode::UNAUTHORIZED),
                JobErrorClass::EmbeddingClient,
            ),
        ] {
            let id = storage
                .enqueue_job(
                    asrv_storage::NewJob {
                        dedupe_key: label,
                        kind: asrv_storage::EMBED_BATCH,
                        max_attempts: 3,
                    },
                    100,
                )
                .unwrap();
            let lease = storage
                .lease_next_job(100, Duration::from_secs(30))
                .unwrap()
                .unwrap();
            assert_eq!(lease.id, id);
            assert!(
                storage
                    .fail_job(&lease, 101, failure_class(&error.into()))
                    .unwrap()
            );
            let dead = storage
                .list_dead_letter_jobs(5)
                .unwrap()
                .into_iter()
                .find(|job| job.id == id)
                .unwrap();
            assert_eq!(dead.attempts, 1);
            assert_eq!(dead.error, expected);
        }
        assert!(
            storage
                .lease_next_job(500, Duration::from_secs(30))
                .unwrap()
                .is_none()
        );
    }
}

use std::{path::Path, sync::Arc, time::Duration};

use asrv_providers::{
    GeneratedArtifact, GeneratedItem, Generation, LlmConfig, LlmInput, LlmProviderPair,
    ProviderError, structured_prompt,
};
use asrv_storage::{
    CaptureSession, JobFinish, JobLease, LlmTaskClass, NewProposal, PrivacyTier, ProposalKind,
    ProposalPrivacyTier, ProposalProducer, ProposalSourceRef, ProposalTarget, StorageBackend,
};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::vmem_enrich::EnrichmentError;

const TASK: LlmTaskClass = LlmTaskClass::DistillSession;

pub(crate) struct Distiller {
    provider: LlmProviderPair,
    policy: asrv_index::ScreenPolicy,
    prompt_sha256: String,
}

impl Distiller {
    pub(crate) fn load(dir: &Path) -> Result<Option<Self>, ProviderError> {
        let config = LlmConfig::load(dir)?;
        let Some(provider) = config.distill_session()? else {
            return Ok(None);
        };
        Ok(Some(Self {
            provider,
            policy: crate::ingest::load_screen_policy(&dir.join("config.json"))
                .map_err(ProviderError::Config)?,
            prompt_sha256: format!("{:x}", Sha256::digest(structured_prompt(TASK))),
        }))
    }

    pub(crate) fn job_lease(&self) -> Duration {
        self.provider.job_lease()
    }

    pub(crate) async fn run(
        &self,
        storage: &Arc<dyn StorageBackend>,
        lease: JobLease,
    ) -> Result<JobFinish, EnrichmentError> {
        let read = Arc::clone(storage);
        let probe = lease.clone();
        let Some(session) = tokio::task::spawn_blocking(move || {
            read.distill_input(&probe, now()?)
                .map_err(|_| EnrichmentError::Storage)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)??
        else {
            return Ok(JobFinish::LeaseLost);
        };
        let Some(tier) = session.privacy_tier() else {
            return Err(EnrichmentError::Storage);
        };
        let input = context(&session, tier, &self.policy);
        let mut drafts = Vec::new();
        if !input.is_empty()
            && let (Generation::Generated { model, items }, served) = self
                .provider
                .generate_structured(storage, lease.id, TASK, &input)
                .await?
        {
            let producer = ProposalProducer {
                provider: served.name().into(),
                model,
                version: served.version().into(),
                prompt_sha256: self.prompt_sha256.clone(),
                created_at: super::creation_timestamp(now()?)
                    .map_err(|_| EnrichmentError::Storage)?,
            };
            drafts.extend(
                items
                    .into_iter()
                    .filter_map(|item| draft(&session, tier, &producer, item)),
            );
        }
        let write = Arc::clone(storage);
        tokio::task::spawn_blocking(move || {
            write
                .finish_distill(&lease, &drafts, now()?)
                .map_err(|_| EnrichmentError::Storage)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)?
    }
}

fn context<'a>(
    session: &'a CaptureSession,
    tier: ProposalPrivacyTier,
    policy: &asrv_index::ScreenPolicy,
) -> Vec<LlmInput<'a>> {
    let rows = session
        .rows
        .iter()
        .filter(|row| {
            let paths = row.paths.iter().map(String::as_str).collect::<Vec<_>>();
            matches!(
                asrv_index::screen_item(
                    asrv_index::ScreenItem {
                        text: &[&row.text],
                        paths: &paths,
                    },
                    policy
                ),
                asrv_index::ScreenOutcome::Accepted(_)
            )
        })
        .collect::<Vec<_>>();
    let count = rows.len().min(128);
    let last = rows.len().saturating_sub(1);
    // Spread the provider frame's context budget across the session rather
    // than sending only the opening events. Keep the full session tier.
    let per_row = (128 * 1024) / count.max(1);
    (0..count)
        .map(|index| {
            let row = rows[index * last / count.saturating_sub(1).max(1)];
            let end = row.text.floor_char_boundary(per_row.min(row.text.len()));
            LlmInput {
                id: &row.id,
                text: &row.text[..end],
                privacy_tier: match tier {
                    ProposalPrivacyTier::Public => PrivacyTier::Standard,
                    ProposalPrivacyTier::Private => PrivacyTier::Private,
                    ProposalPrivacyTier::Pii => PrivacyTier::Pii,
                },
            }
        })
        .collect()
}

fn draft(
    session: &CaptureSession,
    tier: ProposalPrivacyTier,
    producer: &ProposalProducer,
    item: GeneratedItem,
) -> Option<NewProposal> {
    let (kind, text) = match item.artifact {
        GeneratedArtifact::Decision { text } => (ProposalKind::Decision, text),
        GeneratedArtifact::Finding { text } => (ProposalKind::Finding, text),
        GeneratedArtifact::Contract { text } => (ProposalKind::Contract, text),
        GeneratedArtifact::Fail { text } => (ProposalKind::Fail, text),
        _ => return None,
    };
    let label = kind.distilled_label()?;
    if item.source_refs.len() > asrv_storage::MAX_DISTILL_SOURCE_REFS
        || text.len() + label.len() + 2 > asrv_storage::MAX_DISTILL_REVIEW_TEXT_BYTES
        || text.contains(char::from(0))
    {
        return None;
    }
    let source_refs = item
        .source_refs
        .iter()
        .map(|id| {
            let row = session.rows.iter().find(|row| row.id == *id)?;
            Some(ProposalSourceRef {
                kind: ProposalTarget::Amem,
                id: id.clone(),
                sha256: row.sha256.clone(),
            })
        })
        .collect::<Option<Vec<_>>>()?;
    Some(NewProposal {
        target: ProposalTarget::Amem,
        scope: session.project.clone(),
        kind,
        privacy_tier: Some(tier),
        producer: producer.clone(),
        entry_id: Some(source_refs.first()?.id.clone()),
        source_refs,
        expected_sha: None,
        payload: json!({"text": text}),
        uncertainty: None,
        competing_interpretations: Vec::new(),
    })
}

fn now() -> Result<i64, EnrichmentError> {
    crate::unix_seconds().map_err(|_| EnrichmentError::Storage)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use asrv_storage::{CaptureRow, ProposalQuery, ProposalStatus, SqliteStorageBackend};
    use axum::{Json, Router, routing::post};

    use super::*;

    #[tokio::test]
    async fn capture_provenance_is_bound_and_private_provider_fence_precedes_requests() {
        let dir = tempfile::tempdir().unwrap();
        let storage: Arc<dyn StorageBackend> =
            Arc::new(SqliteStorageBackend::open(dir.path()).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/v1", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let called = Arc::clone(&calls);
        let row_id = "a".repeat(64);
        let model_id = row_id.clone();
        let server = tokio::spawn(async move {
            let app = Router::new().route("/v1/chat/completions", post(move || {
                called.fetch_add(1, Ordering::Relaxed);
                let content = json!({"items":[{"artifact":{"kind":"contract","text":"Keep fixture state local."},"sourceRefs":[model_id]}]}).to_string();
                async move { Json(json!({"model":"fixture-model","choices":[{"finish_reason":"stop","message":{"content":content}}]})) }
            }));
            axum::serve(listener, app).await.unwrap();
        });
        for (session, tier, on_prem) in [
            ("aaaaaaaaaaaaaaaa", ProposalPrivacyTier::Private, false),
            ("bbbbbbbbbbbbbbbb", ProposalPrivacyTier::Pii, false),
            ("cccccccccccccccc", ProposalPrivacyTier::Private, true),
        ] {
            std::fs::write(dir.path().join("config.json"), json!({
                "activeDistillSession":"fixture",
                "llmProviders":{"fixture":{"endpoint":endpoint, "model":"fixture-model", "version":"1", "onPrem":on_prem, "allowGatewayFallback":false, "acceptedResponseModels":["fixture-model"]}}
            }).to_string()).unwrap();
            let worker = Distiller::load(dir.path()).unwrap().unwrap();
            let capture = CaptureSession {
                machine_id: "fixture".into(),
                project: "fixture".into(),
                session: session.into(),
                rows: vec![CaptureRow {
                    id: row_id.clone(),
                    sha256: "b".repeat(64),
                    privacy_tier: tier,
                    text: "Fixture evidence.".into(),
                    paths: vec![],
                }],
            };
            let time = now().unwrap();
            assert!(storage.ingest_capture(&capture, time).unwrap());
            assert!(!storage.ingest_capture(&capture, time).unwrap());
            assert!(
                storage
                    .lease_configured_job(time, Duration::from_secs(60), true, true)
                    .unwrap()
                    .is_none()
            );
            let lease = storage
                .lease_enrichment_job(time, Duration::from_secs(60), true, true, true, false)
                .unwrap()
                .unwrap();
            assert_eq!(
                worker.run(&storage, lease).await.unwrap(),
                JobFinish::Completed
            );
            assert_eq!(calls.load(Ordering::Relaxed), usize::from(on_prem));
        }
        let page = storage
            .list_proposals(&ProposalQuery {
                target: ProposalTarget::Amem,
                scope: "fixture".into(),
                status: ProposalStatus::Pending,
                after_id: 0,
                limit: 10,
            })
            .unwrap();
        let [proposal] = page.items.as_slice() else {
            panic!("expected the one on-prem proposal");
        };
        assert_eq!(proposal.draft.kind, ProposalKind::Contract);
        assert_eq!(
            proposal.draft.privacy_tier,
            Some(ProposalPrivacyTier::Private)
        );
        assert_eq!(proposal.draft.entry_id.as_deref(), Some(row_id.as_str()));
        assert_eq!(proposal.draft.source_refs[0].sha256, "b".repeat(64));
        assert_eq!(proposal.draft.producer.model, "fixture-model");
        assert_eq!(proposal.draft.producer.prompt_sha256.len(), 64);
        server.abort();
    }
}

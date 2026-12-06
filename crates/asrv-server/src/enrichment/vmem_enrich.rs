use std::{path::Path, sync::Arc};

use asrv_providers::{
    GeneratedArtifact, Generation, LlmConfig, LlmInput, LlmProviderPair, ProviderError,
    structured_prompt,
};
use asrv_storage::{
    JobErrorClass, JobLease, LlmTaskClass, NewProposal, ProposalKind, ProposalProducer,
    ProposalSourceRef, ProposalTarget, StorageBackend, VmemAssertion, VmemEnrichmentInput,
    VmemEnrichmentRecipe,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::unix_seconds;

const TASK: LlmTaskClass = LlmTaskClass::VmemEnrich;

pub(crate) struct VmemEnricher {
    provider: LlmProviderPair,
    recipe: String,
    prompt_sha256: String,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum EnrichmentError {
    #[error(transparent)]
    Provider(#[from] ProviderError),
    #[error("enrichment storage failed")]
    Storage,
}

pub(crate) const CONFIG_NEXT: &str = "Check activeVmemEnrichment and llmProviders or batchProvider in config.json, or ASRV_LLM_PROVIDERS if set.";

impl EnrichmentError {
    pub(crate) fn job_class(&self) -> JobErrorClass {
        match self {
            Self::Provider(ProviderError::ModelMismatch) => JobErrorClass::ProviderModelMismatch,
            Self::Provider(ProviderError::InvalidInput | ProviderError::InputRejected(_)) => {
                JobErrorClass::EnrichmentInput
            }
            Self::Provider(ProviderError::Response) => JobErrorClass::EnrichmentResponse,
            Self::Provider(
                ProviderError::Credential
                | ProviderError::Client(
                    reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN,
                ),
            ) => JobErrorClass::EnrichmentAuth,
            Self::Provider(ProviderError::Config(_) | ProviderError::Client(_)) => {
                JobErrorClass::EnrichmentConfig
            }
            _ => JobErrorClass::Transient,
        }
    }
}

pub(crate) fn configuration_status(data_dir: &Path) -> Value {
    match VmemEnricher::load(data_dir) {
        Ok(Some(_)) => json!({"state":"active"}),
        Ok(None) => json!({"state":"disabled"}),
        Err(error) => json!({"state":"misconfigured","cause":error.to_string(),"next":CONFIG_NEXT}),
    }
}

impl VmemEnricher {
    pub(crate) fn job_lease(&self) -> std::time::Duration {
        self.provider.job_lease()
    }

    pub(crate) fn load(data_dir: &Path) -> Result<Option<Self>, ProviderError> {
        let Some(provider) = LlmConfig::load(data_dir)?.vmem_enrichment()? else {
            return Ok(None);
        };
        let prompt_sha256 = format!("{:x}", Sha256::digest(structured_prompt(TASK)));
        let identity = serde_json::to_vec(&(&prompt_sha256, provider.recipe_identity()))
            .map_err(|_| ProviderError::Config("could not encode vmem enrichment recipe"))?;
        Ok(Some(Self {
            provider,
            prompt_sha256,
            recipe: format!("{:x}", Sha256::digest(identity)),
        }))
    }

    pub(crate) fn queue(&self, storage: &dyn StorageBackend) -> Result<(), EnrichmentError> {
        storage
            .queue_vmem_enrichment(
                &VmemEnrichmentRecipe {
                    fingerprint: &self.recipe,
                },
                now()?,
            )
            .map_err(|_| EnrichmentError::Storage)
    }

    pub(crate) async fn run(
        &self,
        storage: &Arc<dyn StorageBackend>,
        lease: JobLease,
    ) -> Result<asrv_storage::JobFinish, EnrichmentError> {
        let read = Arc::clone(storage);
        let probe = lease.clone();
        let input = tokio::task::spawn_blocking(move || {
            read.vmem_enrichment_input(&probe, now()?)
                .map_err(|_| EnrichmentError::Storage)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)??;
        let mut drafts = Vec::new();
        if let Some(input) = input.filter(|input| input.recipe == self.recipe) {
            if format!("{:x}", Sha256::digest(input.body.as_bytes())) != input.sha256 {
                return Err(EnrichmentError::Storage);
            }
            let note = LlmInput {
                id: &input.stem,
                text: &input.body,
                privacy_tier: input.privacy_tier,
            };
            if let (Generation::Generated { model, items }, served) = self
                .provider
                .generate_structured(storage, lease.id, TASK, &[note])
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
                let read = Arc::clone(storage);
                drafts = tokio::task::spawn_blocking(move || {
                    let mut drafts = Vec::new();
                    let mut summary_seen = false;
                    for item in items {
                        if let Some(proposal) =
                            draft(read.as_ref(), &input, &producer, item.artifact)?
                        {
                            if proposal.kind == ProposalKind::Summary {
                                if summary_seen {
                                    continue;
                                }
                                summary_seen = true;
                            }
                            drafts.push(proposal);
                        }
                    }
                    Ok::<_, EnrichmentError>(drafts)
                })
                .await
                .map_err(|_| EnrichmentError::Storage)??;
            }
        }
        let write = Arc::clone(storage);
        tokio::task::spawn_blocking(move || {
            write
                .finish_vmem_enrichment(&lease, &drafts, now()?)
                .map_err(|_| EnrichmentError::Storage)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)?
    }
}

fn now() -> Result<i64, EnrichmentError> {
    unix_seconds().map_err(|_| EnrichmentError::Storage)
}

fn draft(
    storage: &dyn StorageBackend,
    note: &VmemEnrichmentInput,
    producer: &ProposalProducer,
    artifact: GeneratedArtifact,
) -> Result<Option<NewProposal>, EnrichmentError> {
    let path = format!("notes/{}.md", note.stem);
    if path.len() > 1024 {
        return Ok(None);
    }
    let mut refs = vec![vmem_ref(&note.stem, &note.sha256)];
    let (kind, payload): (ProposalKind, Value) = match artifact {
        GeneratedArtifact::Summary { text } if summary_sentences(&text) <= 3 => {
            (ProposalKind::Summary, json!({"path":path,"text":text}))
        }
        GeneratedArtifact::InferLink { target, rationale }
            if writable_stem(&note.stem) && writable_stem(&target) && target != note.stem =>
        {
            let Some(hash) = storage
                .vmem_current_hash(&note.vault, &target)
                .map_err(|_| EnrichmentError::Storage)?
            else {
                return Ok(None);
            };
            refs.push(vmem_ref(&target, &hash));
            (
                ProposalKind::InferLink,
                json!({"op":"infer-link","path":path,"target":target,"expectedSha":note.sha256,"rationale":rationale}),
            )
        }
        GeneratedArtifact::Assertion {
            subject,
            relation,
            value,
            valid_from,
            evidence_quote,
        } => {
            let assertion = VmemAssertion {
                subject,
                relation,
                value,
                valid_from,
                evidence_quote,
                expected_sha: note.sha256.clone(),
            };
            if !assertion.validate() || !assertion.evidence_occurs_once(&note.body) {
                return Ok(None);
            }
            let payload = serde_json::to_value(assertion).map_err(|_| EnrichmentError::Storage)?;
            (ProposalKind::Assertion, payload)
        }
        _ => return Ok(None),
    };
    // Vault-mem v0.22.0 accepts model/version metadata up to 256/64 bytes via MCP.
    if producer.model.len() > 256 || producer.version.len() > 64 {
        return Ok(None);
    }
    Ok(Some(NewProposal {
        privacy_tier: None,
        target: ProposalTarget::Vmem,
        scope: note.vault.clone(),
        kind,
        producer: producer.clone(),
        source_refs: refs,
        expected_sha: Some(note.sha256.clone()),
        entry_id: None,
        payload,
        uncertainty: None,
        competing_interpretations: Vec::new(),
    }))
}

fn vmem_ref(id: &str, sha: &str) -> ProposalSourceRef {
    ProposalSourceRef {
        kind: ProposalTarget::Vmem,
        id: id.into(),
        sha256: sha.into(),
    }
}

/// Vault-mem v0.22.0 proposal paths use flat lowercase ASCII and at most 200 bytes.
pub(crate) fn writable_stem(stem: &str) -> bool {
    let mut bytes = stem.bytes();
    stem.len() <= 191
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn summary_sentences(text: &str) -> usize {
    text.split(['.', '!', '?', '。', '！', '？'])
        .filter(|part| part.chars().any(char::is_alphanumeric))
        .count()
        .max(1)
}

#[cfg(test)]
mod tests;

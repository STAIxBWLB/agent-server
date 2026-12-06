use std::{path::Path, sync::Arc};

use asrv_providers::{
    GeneratedArtifact, GeneratedItem, Generation, LlmConfig, LlmInput, LlmProviderPair,
    ProviderError, structured_prompt,
};
use asrv_storage::{
    HygienePair, HygieneScan, JobLease, LlmTaskClass, NewProposal, ProposalKind, ProposalProducer,
    ProposalSourceRef, ProposalTarget, StorageBackend,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::vmem_enrich::EnrichmentError;

const TASK: LlmTaskClass = LlmTaskClass::AmemHygiene;

#[derive(Default, PartialEq, Eq)]
pub(crate) enum HygieneStatus {
    #[default]
    Disabled,
    Active,
    Misconfigured(String),
    ScanFailed,
}

impl HygieneStatus {
    pub(crate) fn report(&self) -> serde_json::Value {
        match self {
            Self::Disabled => json!({"state":"disabled"}),
            Self::Active => json!({"state":"active"}),
            Self::Misconfigured(cause) => json!({
                "state":"misconfigured","cause":cause,
                "next":"Check activeAmemHygiene and llmProviders or batchProvider in config.json.",
            }),
            Self::ScanFailed => json!({
                "state":"scan_failed","cause":"The server could not scan the indexed amem vectors.",
                "next":"Check server storage health and rebuild the active embedding namespace if its vectors are invalid.",
            }),
        }
    }

    pub(crate) fn update(&mut self, next: Self) {
        if *self == next {
            return;
        }
        if matches!(next, Self::Misconfigured(_) | Self::ScanFailed) {
            // The cause stays in /v1/status; the log names the state only.
            let state = if matches!(next, Self::ScanFailed) {
                "scan_failed"
            } else {
                "misconfigured"
            };
            crate::log::emit(
                crate::log::Level::Error,
                "hygiene.status",
                &[("state", state.into())],
            );
        }
        *self = next;
    }
}

pub(crate) struct AmemHygiene {
    provider: LlmProviderPair,
    recipe: String,
    prompt_sha256: String,
}

impl AmemHygiene {
    pub(crate) fn job_lease(&self) -> std::time::Duration {
        self.provider.job_lease()
    }

    pub(crate) fn load(data_dir: &Path) -> Result<Option<Self>, ProviderError> {
        let Some(provider) = LlmConfig::load(data_dir)?.amem_hygiene()? else {
            return Ok(None);
        };
        let prompt_sha256 = format!("{:x}", Sha256::digest(structured_prompt(TASK)));
        let recipe = serde_json::to_vec(&(&prompt_sha256, provider.recipe_identity()))
            .map_err(|_| ProviderError::Config("could not encode amem hygiene recipe"))?;
        Ok(Some(Self {
            provider,
            recipe: format!("{:x}", Sha256::digest(recipe)),
            prompt_sha256,
        }))
    }

    pub(crate) fn scan(
        &self,
        storage: &dyn StorageBackend,
        after: i64,
    ) -> Result<HygieneScan, EnrichmentError> {
        storage
            .scan_amem_hygiene(&self.recipe, after, now()?)
            .map_err(|_| EnrichmentError::Storage)
    }

    pub(crate) async fn run(
        &self,
        storage: &Arc<dyn StorageBackend>,
        lease: JobLease,
    ) -> Result<asrv_storage::JobFinish, EnrichmentError> {
        let read = Arc::clone(storage);
        let probe = lease.clone();
        let pair = tokio::task::spawn_blocking(move || {
            read.amem_hygiene_input(&probe, now()?)
                .map_err(|_| EnrichmentError::Storage)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)??;
        let mut proposal = None;
        if let Some(pair) = pair.filter(|pair| pair.recipe == self.recipe) {
            let input = pair.entries.each_ref().map(|entry| LlmInput {
                id: &entry.id,
                text: &entry.body,
                privacy_tier: entry.tier,
            });
            if let (Generation::Generated { model, items }, served) = self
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
                proposal = items
                    .into_iter()
                    .find_map(|item| draft(&pair, producer.clone(), item));
            }
        }
        let write = Arc::clone(storage);
        tokio::task::spawn_blocking(move || {
            write
                .finish_amem_hygiene(&lease, proposal.as_slice(), now()?)
                .map_err(|_| EnrichmentError::Storage)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)?
    }
}

fn now() -> Result<i64, EnrichmentError> {
    crate::unix_seconds().map_err(|_| EnrichmentError::Storage)
}

fn draft(
    pair: &HygienePair,
    producer: ProposalProducer,
    item: GeneratedItem,
) -> Option<NewProposal> {
    let [a, b] = &pair.entries;
    if item.source_refs.len() != 2
        || !item.source_refs.contains(&a.id)
        || !item.source_refs.contains(&b.id)
    {
        return None;
    }
    let entries = pair
        .entries
        .each_ref()
        .map(|entry| json!({"entryId":entry.id,"at":entry.authored_at}));
    let (kind, binding, payload) = match item.artifact {
        GeneratedArtifact::Consolidate { text } => (
            ProposalKind::Consolidate,
            &a.id,
            json!({"text":text,"entries":entries}),
        ),
        GeneratedArtifact::Contradicts { text } => (
            ProposalKind::Contradicts,
            &a.id,
            json!({"text":text,"entries":entries}),
        ),
        GeneratedArtifact::Supersedes { text } => {
            let a_at = OffsetDateTime::parse(&a.authored_at, &Rfc3339).ok()?;
            let b_at = OffsetDateTime::parse(&b.authored_at, &Rfc3339).ok()?;
            let (older, newer) = match a_at.cmp(&b_at) {
                std::cmp::Ordering::Less => (&a.id, &b.id),
                std::cmp::Ordering::Greater => (&b.id, &a.id),
                std::cmp::Ordering::Equal => return None,
            };
            (
                ProposalKind::Supersedes,
                older,
                json!({"text":text,"entries":entries,"olderEntryId":older,"newerEntryId":newer}),
            )
        }
        _ => return None,
    };
    Some(NewProposal {
        privacy_tier: Some(asrv_storage::ProposalPrivacyTier::from(a.tier).max(b.tier.into())),
        target: ProposalTarget::Amem,
        scope: pair.project.clone(),
        kind,
        producer,
        source_refs: pair
            .entries
            .each_ref()
            .map(|entry| ProposalSourceRef {
                kind: ProposalTarget::Amem,
                id: entry.id.clone(),
                sha256: entry.sha.clone(),
            })
            .into(),
        expected_sha: None,
        entry_id: Some(binding.clone()),
        payload,
        uncertainty: None,
        competing_interpretations: Vec::new(),
    })
}

#[cfg(test)]
mod tests;

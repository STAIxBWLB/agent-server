use std::{collections::BTreeSet, path::Path, sync::Arc, time::Duration};

use asrv_index::PrivacyTier;
use asrv_providers::{
    GeneratedArtifact, Generation, LlmConfig, LlmInput, LlmProviderPair, MAX_LLM_INPUT_ITEMS,
    MAX_LLM_INPUT_TEXT_BYTES, ProviderError, structured_prompt,
};
use asrv_storage::{
    JobFinish, JobLease, LlmTaskClass, NewSkillCandidate, NewSkillCandidateJob, SKILL_MINER,
    SkillCandidateKind, SkillCandidateProducer, SkillCandidateSource, SkillCandidateSourceKind,
    StorageBackend, skill_candidate_group_sha256,
};
use sha2::{Digest, Sha256};

use super::{
    skill_miner::{
        SkillCluster, SkillMiningEpisode, SkillMiningError, SkillMiningSource, mine_skill_clusters,
    },
    vmem_enrich::EnrichmentError,
};

const TASK: LlmTaskClass = LlmTaskClass::SkillMiner;
const MAX_CANDIDATE_BYTES: usize = 16 * 1024;

pub(crate) struct SkillCandidateMiner {
    provider: LlmProviderPair,
    recipe: String,
    prompt_sha256: String,
}

impl SkillCandidateMiner {
    pub(crate) fn load(dir: &Path) -> Result<Option<Self>, ProviderError> {
        let Some(provider) = LlmConfig::load(dir)?.skill_miner()? else {
            return Ok(None);
        };
        let prompt_sha256 = format!("{:x}", Sha256::digest(structured_prompt(TASK)));
        let recipe = serde_json::to_vec(&(&prompt_sha256, provider.recipe_identity()))
            .map_err(|_| ProviderError::Config("could not encode skill miner recipe"))?;
        Ok(Some(Self {
            provider,
            recipe: format!("{:x}", Sha256::digest(recipe)),
            prompt_sha256,
        }))
    }

    pub(crate) fn job_lease(&self) -> Duration {
        self.provider.job_lease()
    }

    pub(crate) async fn scan(
        &self,
        storage: Arc<dyn StorageBackend>,
        data_dir: std::path::PathBuf,
    ) -> Result<u64, EnrichmentError> {
        let mined = mine_skill_clusters(Arc::clone(&storage), data_dir)
            .await
            .map_err(skill_mining_error)?;
        let mut queued = 0;
        for cluster in &mined.clusters {
            if select_inputs(cluster).is_empty() {
                continue;
            }
            let group_sha256 = skill_candidate_group_sha256(&cluster.group_scopes);
            let cluster_sha256 = cluster_fingerprint(cluster);
            let dedupe_key = serde_json::to_string(&(
                SKILL_MINER,
                &self.recipe,
                &group_sha256,
                &cluster.seed_ref,
                &cluster_sha256,
            ))
            .map_err(|_| EnrichmentError::Storage)?;
            let job = NewSkillCandidateJob {
                dedupe_key,
                group_scopes: cluster.group_scopes.clone(),
                group_sha256,
                seed_ref: cluster.seed_ref.clone(),
                cluster_sha256,
                recipe: self.recipe.clone(),
            };
            let write = Arc::clone(&storage);
            let now = crate::unix_seconds().map_err(|_| EnrichmentError::Storage)?;
            let inserted =
                tokio::task::spawn_blocking(move || write.queue_skill_candidate_job(&job, now))
                    .await
                    .map_err(|_| EnrichmentError::Storage)?
                    .map_err(|_| EnrichmentError::Storage)?;
            queued += u64::from(inserted.is_some());
        }
        Ok(queued)
    }

    pub(crate) async fn run(
        &self,
        storage: &Arc<dyn StorageBackend>,
        data_dir: std::path::PathBuf,
        lease: JobLease,
    ) -> Result<JobFinish, EnrichmentError> {
        let read = Arc::clone(storage);
        let probe = lease.clone();
        let now = crate::unix_seconds().map_err(|_| EnrichmentError::Storage)?;
        let job = tokio::task::spawn_blocking(move || read.skill_candidate_job_input(&probe, now))
            .await
            .map_err(|_| EnrichmentError::Storage)?
            .map_err(|_| EnrichmentError::Storage)?;
        let Some(job) = job else {
            return Ok(JobFinish::LeaseLost);
        };
        if job.already_drafted || job.recipe != self.recipe {
            let write = Arc::clone(storage);
            let now = crate::unix_seconds().map_err(|_| EnrichmentError::Storage)?;
            return tokio::task::spawn_blocking(move || {
                write.finish_skill_candidate_job(&lease, None, now)
            })
            .await
            .map_err(|_| EnrichmentError::Storage)?
            .map_err(|_| EnrichmentError::Storage);
        }

        let mined = mine_skill_clusters(Arc::clone(storage), data_dir)
            .await
            .map_err(skill_mining_error)?;
        let cluster = mined.clusters.iter().find(|cluster| {
            cluster.group_scopes == job.group_scopes
                && skill_candidate_group_sha256(&cluster.group_scopes) == job.group_sha256
                && cluster.seed_ref == job.seed_ref
                && cluster_fingerprint(cluster) == job.cluster_sha256
        });
        let candidate = if let Some(cluster) = cluster {
            self.draft(storage, &lease, cluster).await?
        } else {
            None
        };
        let write = Arc::clone(storage);
        let now = crate::unix_seconds().map_err(|_| EnrichmentError::Storage)?;
        tokio::task::spawn_blocking(move || {
            write.finish_skill_candidate_job(&lease, candidate.as_ref(), now)
        })
        .await
        .map_err(|_| EnrichmentError::Storage)?
        .map_err(|_| EnrichmentError::Storage)
    }

    async fn draft(
        &self,
        storage: &Arc<dyn StorageBackend>,
        lease: &JobLease,
        cluster: &SkillCluster,
    ) -> Result<Option<NewSkillCandidate>, EnrichmentError> {
        let privacy_tier = cluster_privacy_tier(cluster);
        let selected = select_inputs(cluster);
        let inputs = selected
            .iter()
            .map(|input| LlmInput {
                id: &input.id,
                text: &input.text,
                privacy_tier,
            })
            .collect::<Vec<_>>();
        if inputs.is_empty() {
            return Ok(None);
        }
        let (generation, served) = self
            .provider
            .generate_structured(storage, lease.id, TASK, &inputs)
            .await?;
        let Generation::Generated { model, mut items } = generation else {
            return Ok(None);
        };
        let Some(item) = items.pop() else {
            return Ok(None);
        };
        let mut sources = Vec::with_capacity(item.source_refs.len());
        for source_ref in &item.source_refs {
            let Some(input) = selected.iter().find(|input| &input.id == source_ref) else {
                return Ok(None);
            };
            sources.push(candidate_source(input.episode));
        }
        if !supports_sources(&sources) {
            return Ok(None);
        }
        if sources.len() > asrv_storage::MAX_SKILL_CANDIDATE_SOURCES {
            return Ok(None);
        }
        let (kind, text, observed_date, recheck_condition) = match item.artifact {
            GeneratedArtifact::Skill {
                text,
                observed_date,
                recheck_condition,
            } => (
                SkillCandidateKind::Skill,
                text,
                observed_date,
                recheck_condition,
            ),
            GeneratedArtifact::Rule {
                text,
                observed_date,
                recheck_condition,
            } => (
                SkillCandidateKind::Rule,
                text,
                observed_date,
                recheck_condition,
            ),
            _ => return Ok(None),
        };
        let refs = sources
            .iter()
            .map(|source| match &source.finding_id {
                Some(finding_id) => format!("{}#{}", source.reference, finding_id),
                None => source.reference.clone(),
            })
            .collect::<Vec<_>>()
            .join(", ");
        let draft = format!(
            "{}\n\nObserved: {}.\nIncident refs: {}.\nRecheck when: {}",
            text, observed_date, refs, recheck_condition
        );
        if draft.len() > MAX_CANDIDATE_BYTES {
            return Ok(None);
        }
        let now = crate::unix_seconds().map_err(|_| EnrichmentError::Storage)?;
        Ok(Some(NewSkillCandidate {
            group_scopes: cluster.group_scopes.clone(),
            group_sha256: skill_candidate_group_sha256(&cluster.group_scopes),
            seed_ref: cluster.seed_ref.clone(),
            recipe: self.recipe.clone(),
            kind,
            draft,
            sources,
            privacy_tier,
            producer: SkillCandidateProducer {
                provider: served.name().to_owned(),
                model,
                version: served.version().to_owned(),
                prompt_sha256: self.prompt_sha256.clone(),
                created_at: now,
            },
        }))
    }
}

fn skill_mining_error(error: SkillMiningError) -> EnrichmentError {
    match error {
        SkillMiningError::Provider => EnrichmentError::Provider(ProviderError::Config(
            "skill mining embedding provider is unavailable or mismatched",
        )),
        SkillMiningError::Config | SkillMiningError::Storage | SkillMiningError::Join => {
            EnrichmentError::Storage
        }
    }
}

fn cluster_fingerprint(cluster: &SkillCluster) -> String {
    let sources = cluster
        .episodes
        .iter()
        .map(|episode| {
            (
                &episode.episode_id,
                &episode.content_sha256,
                &episode.task,
                episode.pr,
            )
        })
        .collect::<Vec<_>>();
    let encoded =
        serde_json::to_vec(&(cluster.group_scopes.as_slice(), &cluster.seed_ref, sources))
            .expect("skill cluster fields serialize");
    format!("{:x}", Sha256::digest(encoded))
}

struct ClusterInput<'a> {
    /// Request-local, because an episode ID can be longer than a provider input ID may be.
    id: String,
    episode: &'a SkillMiningEpisode,
    text: String,
}

/// Picks the evidence one request can carry. The smallest set that meets the support rule goes
/// in first, so the provider limits never drop it. Empty when no such set fits.
fn select_inputs(cluster: &SkillCluster) -> Vec<ClusterInput<'_>> {
    let texts = cluster
        .episodes
        .iter()
        .map(episode_text)
        .collect::<Vec<_>>();
    let size = |chosen: &BTreeSet<usize>| chosen.iter().map(|&i| texts[i].len()).sum::<usize>();
    let mut by_size = (0..texts.len()).collect::<Vec<_>>();
    by_size.sort_by_key(|&i| texts[i].len());

    let task = |i: usize| {
        let episode = &cluster.episodes[i];
        Some((episode.project.clone(), episode.task.clone()?))
    };
    let pr = |i: usize| {
        let episode = &cluster.episodes[i];
        Some((episode.project.clone(), episode.pr?.to_string()))
    };
    let smallest_support = |key: &dyn Fn(usize) -> Option<(String, String)>| {
        let first = by_size.iter().copied().find(|&i| key(i).is_some())?;
        let second = by_size
            .iter()
            .copied()
            .find(|&i| key(i).is_some() && key(i) != key(first))?;
        let third = by_size
            .iter()
            .copied()
            .find(|&i| i != first && i != second)?;
        Some(BTreeSet::from([first, second, third]))
    };
    let Some(mut chosen) = [smallest_support(&task), smallest_support(&pr)]
        .into_iter()
        .flatten()
        .min_by_key(&size)
        .filter(|chosen| size(chosen) <= MAX_LLM_INPUT_TEXT_BYTES)
    else {
        return Vec::new();
    };
    let mut remaining = MAX_LLM_INPUT_TEXT_BYTES - size(&chosen);
    for (i, text) in texts.iter().enumerate() {
        if chosen.len() == MAX_LLM_INPUT_ITEMS {
            break;
        }
        if text.len() <= remaining && chosen.insert(i) {
            remaining -= text.len();
        }
    }
    cluster
        .episodes
        .iter()
        .zip(texts)
        .enumerate()
        .filter(|(i, _)| chosen.contains(i))
        .map(|(i, (episode, text))| ClusterInput {
            id: format!("e{}", i + 1),
            episode,
            text,
        })
        .collect()
}

fn episode_text(episode: &SkillMiningEpisode) -> String {
    let source = match &episode.source {
        SkillMiningSource::Amem { .. } => {
            format!("ref={} hash={}", episode.reference, episode.content_sha256)
        }
        SkillMiningSource::Arev { finding_id, .. } => format!(
            "ref={} findingId={} hash={}",
            episode.reference, finding_id, episode.content_sha256
        ),
    };
    format!(
        "source: {source}\nproject: {}\nobservedAt: {}\ntask: {}\npr: {}\nevidence:\n{}",
        episode.project,
        episode.at,
        episode.task.as_deref().unwrap_or("(none)"),
        episode
            .pr
            .map_or_else(|| "(none)".into(), |pr| pr.to_string()),
        episode.text
    )
}

fn candidate_source(episode: &SkillMiningEpisode) -> SkillCandidateSource {
    let (kind, finding_id) = match &episode.source {
        SkillMiningSource::Amem { .. } => (SkillCandidateSourceKind::Amem, None),
        SkillMiningSource::Arev { finding_id, .. } => {
            (SkillCandidateSourceKind::Arev, Some(finding_id.clone()))
        }
    };
    SkillCandidateSource {
        kind,
        reference: episode.reference.clone(),
        finding_id,
        project: episode.project.clone(),
        content_sha256: episode.content_sha256.clone(),
        episode_id: episode.episode_id.clone(),
        task: episode.task.clone(),
        pr: episode.pr,
    }
}

fn supports_sources(sources: &[SkillCandidateSource]) -> bool {
    asrv_storage::skill_candidate_supports_rule(sources)
}

fn cluster_privacy_tier(cluster: &SkillCluster) -> PrivacyTier {
    cluster
        .episodes
        .iter()
        .map(|episode| episode.privacy_tier)
        .max_by_key(|tier| match tier {
            PrivacyTier::Standard => 0,
            PrivacyTier::Private => 1,
            PrivacyTier::Pii => 2,
        })
        .unwrap_or(PrivacyTier::Standard)
}

#[cfg(test)]
#[path = "skill_candidates_tests.rs"]
mod tests;

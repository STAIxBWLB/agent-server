use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use asrv_providers::{EmbedItem, EmbeddingConfig, EmbeddingInput};
use asrv_storage::{
    ArevDescriptorVector, LineageScope, ScopeKind, SkillMiningAmem, SkillMiningArevReview,
    SkillMiningInputs, StorageBackend,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

const DEFAULT_SIMILARITY_THRESHOLD: f64 = 0.90;
const MAX_CONFIG_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub(crate) enum SkillMiningError {
    Config,
    Provider,
    Storage,
    Join,
}

#[derive(Default)]
pub(crate) struct SkillMiningCounts {
    pub null_kind_ignored: u64,
    pub arev_without_pr: u64,
    pub arev_positional_ids: u64,
    pub arev_invalid_rows: u64,
    pub arev_missing_time: u64,
    pub arev_selected: u64,
    pub arev_skipped_off_prem: u64,
    pub arev_embedding_failed: u64,
    pub amem_missing_vector: u64,
    pub episode_missing_time: u64,
    pub unsupported_clusters: u64,
}

pub(crate) struct SkillMiningResult {
    pub namespace_id: Option<String>,
    pub similarity_threshold: f64,
    pub counts: SkillMiningCounts,
    /// Only clusters that meet the distinct-episode and task/PR support rule.
    pub clusters: Vec<SkillCluster>,
}

pub(crate) struct SkillCluster {
    pub group_scopes: Vec<LineageScope>,
    /// Stable identity of the seed episode, distinct from its citation ref.
    pub seed_ref: String,
    pub support: SkillClusterSupport,
    pub episodes: Vec<SkillMiningEpisode>,
}

pub(crate) struct SkillClusterSupport {
    pub episodes: usize,
    pub tasks: usize,
    pub prs: usize,
}

pub(crate) struct SkillMiningEpisode {
    /// Citation ref used by the drafting phase, e.g. `mem:<entryId>` or `review:<packetId>`.
    pub reference: String,
    /// Unique stable key that includes project and finding id where needed.
    pub episode_id: String,
    pub project: String,
    pub content_sha256: String,
    pub at: String,
    pub task: Option<String>,
    pub pr: Option<u64>,
    pub privacy_tier: PrivacyTier,
    /// Amem body or the stored-field Arev descriptor. Arev finding prose is never read.
    pub text: String,
    pub source: SkillMiningSource,
}

pub(crate) enum SkillMiningSource {
    Amem {
        entry_id: String,
    },
    Arev {
        packet_id: String,
        finding_id: String,
    },
}

struct VectorEpisode {
    episode: SkillMiningEpisode,
    at_nanos: i128,
    sort_ref: String,
    sort_episode_id: String,
    namespace_id: String,
    vector: Vec<f32>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct SkillMinerConfig {
    skill_miner_similarity_threshold: Option<f64>,
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct FindingKey {
    project: String,
    pr: u64,
    finding_id: String,
}

struct FindingSnapshot {
    review: SkillMiningArevReview,
    finding: crate::ingest::ArevFinding,
    at_nanos: i128,
}

struct DispositionEvent {
    at_nanos: i128,
    priority: u8,
    tie: String,
    disposition: String,
}

#[derive(Default)]
struct FindingReplay {
    latest_record_order: Option<(i128, String, String)>,
    latest_record: Option<FindingSnapshot>,
    dispositions: Vec<DispositionEvent>,
}

struct SelectedFinding {
    project: String,
    pr: u64,
    packet_id: String,
    finding_id: String,
    content_sha256: String,
    at: String,
    at_nanos: i128,
    descriptor: String,
    descriptor_sha256: String,
}

pub(crate) async fn mine_skill_clusters(
    storage: Arc<dyn StorageBackend>,
    data_dir: PathBuf,
) -> Result<SkillMiningResult, SkillMiningError> {
    let groups = crate::lineage::load_groups(&data_dir).ok_or(SkillMiningError::Config)?;
    let similarity_threshold = load_threshold(&data_dir)?;
    let groups = groups
        .into_iter()
        .filter(|group| group.iter().any(|scope| scope.kind == ScopeKind::Project))
        .collect::<Vec<_>>();
    let projects = groups
        .iter()
        .flat_map(|group| group.iter())
        .filter(|scope| scope.kind == ScopeKind::Project)
        .map(|scope| scope.id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if projects.is_empty() {
        return Ok(SkillMiningResult {
            namespace_id: None,
            similarity_threshold,
            counts: SkillMiningCounts::default(),
            clusters: Vec::new(),
        });
    }

    let read = Arc::clone(&storage);
    let stage = tokio::task::spawn_blocking(move || read.active_embedding_stage())
        .await
        .map_err(|_| SkillMiningError::Join)?
        .map_err(|_| SkillMiningError::Storage)?;
    let Some(stage) = stage else {
        return Ok(SkillMiningResult {
            namespace_id: None,
            similarity_threshold,
            counts: SkillMiningCounts::default(),
            clusters: Vec::new(),
        });
    };
    let provider_config =
        EmbeddingConfig::load(&data_dir).map_err(|_| SkillMiningError::Provider)?;
    let provider = provider_config
        .provider(&stage.provider)
        .map_err(|_| SkillMiningError::Provider)?;
    let provider_namespace = provider.namespace();
    if provider_namespace.id() != stage.namespace_id || provider.on_prem() != stage.on_prem {
        return Err(SkillMiningError::Provider);
    }
    let namespace_id = stage.namespace_id.clone();
    let model = provider_namespace.model.to_owned();
    let version = provider_namespace.version.to_owned();
    let dimensions = provider_namespace.dimensions;
    let namespace = EmbeddingNamespace {
        model: &model,
        version: &version,
        dimensions,
    };
    let read = Arc::clone(&storage);
    let input_model = model.clone();
    let input_version = version.clone();
    let inputs = tokio::task::spawn_blocking(move || {
        let input_namespace = EmbeddingNamespace {
            model: &input_model,
            version: &input_version,
            dimensions,
        };
        read.skill_mining_inputs(&projects, &input_namespace)
    })
    .await
    .map_err(|_| SkillMiningError::Join)?
    .map_err(|_| SkillMiningError::Storage)?;
    let mut counts = SkillMiningCounts {
        null_kind_ignored: inputs.null_kind_count,
        ..SkillMiningCounts::default()
    };
    let selected = select_arev_findings(&inputs, &mut counts);
    counts.arev_selected = selected.len() as u64;

    let mut descriptor_vectors = BTreeMap::<String, Vec<f32>>::new();
    if provider.on_prem() {
        if !selected.is_empty() {
            require_upstream_model_pin(stage.upstream_model.as_deref())?;
        }
        let hashes = selected
            .iter()
            .map(|finding| finding.descriptor_sha256.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let read = Arc::clone(&storage);
        let model_for_read = model.clone();
        let version_for_read = version.clone();
        let vectors = tokio::task::spawn_blocking(move || {
            let namespace = EmbeddingNamespace {
                model: &model_for_read,
                version: &version_for_read,
                dimensions,
            };
            read.arev_descriptor_vectors(&namespace, &hashes)
        })
        .await
        .map_err(|_| SkillMiningError::Join)?
        .map_err(|_| SkillMiningError::Storage)?;
        for vector in vectors {
            descriptor_vectors.insert(vector.descriptor_sha256, vector.vector);
        }

        let mut missing = BTreeMap::<String, (&SelectedFinding, u64)>::new();
        for finding in &selected {
            if !descriptor_vectors.contains_key(&finding.descriptor_sha256) {
                let entry = missing
                    .entry(finding.descriptor_sha256.clone())
                    .or_insert((finding, 0));
                entry.1 += 1;
            }
        }
        // Embed in worker-sized batches under the per-call deadline, storing each
        // batch before the next so a failed run resumes where it stopped.
        let missing = missing.into_iter().collect::<Vec<_>>();
        for batch in missing.chunks(crate::embed_worker::BATCH_SIZE as usize) {
            let embedding_inputs = batch
                .iter()
                .map(|(_, (finding, _))| EmbeddingInput {
                    text: &finding.descriptor,
                    privacy_tier: PrivacyTier::Private,
                })
                .collect::<Vec<_>>();
            let outcome =
                tokio::time::timeout(Duration::from_secs(20), provider.embed(&embedding_inputs))
                    .await
                    .map_err(|_| SkillMiningError::Provider)?
                    .map_err(|_| SkillMiningError::Provider)?;
            let has_vectors = outcome
                .items
                .iter()
                .any(|item| matches!(item, EmbedItem::Written(_)));
            if has_vectors
                && !upstream_model_matches(
                    stage.upstream_model.as_deref(),
                    outcome.upstream_model.as_deref(),
                )
            {
                return Err(SkillMiningError::Provider);
            }
            let mut new_vectors = Vec::new();
            for ((descriptor_sha256, (_, occurrences)), item) in batch.iter().zip(outcome.items) {
                match item {
                    EmbedItem::Written(vector) => {
                        descriptor_vectors.insert(descriptor_sha256.clone(), vector.clone());
                        new_vectors.push(ArevDescriptorVector {
                            descriptor_sha256: descriptor_sha256.clone(),
                            vector,
                        });
                    }
                    EmbedItem::SkippedOffPrem => counts.arev_skipped_off_prem += occurrences,
                    EmbedItem::Failed(_) => counts.arev_embedding_failed += occurrences,
                }
            }
            if !new_vectors.is_empty() {
                let write = Arc::clone(&storage);
                let model_for_write = model.clone();
                let version_for_write = version.clone();
                tokio::task::spawn_blocking(move || {
                    let namespace = EmbeddingNamespace {
                        model: &model_for_write,
                        version: &version_for_write,
                        dimensions,
                    };
                    write.put_arev_descriptor_vectors(&namespace, &new_vectors)
                })
                .await
                .map_err(|_| SkillMiningError::Join)?
                .map_err(|_| SkillMiningError::Storage)?;
            }
        }
    } else {
        counts.arev_skipped_off_prem = selected.len() as u64;
    }

    let mut amem_candidates = Vec::new();
    for amem in &inputs.amem_failures {
        let Some(vector) = amem.vector.as_ref() else {
            counts.amem_missing_vector += 1;
            continue;
        };
        let Some(at_nanos) = parse_time(amem.authored_at.as_deref()) else {
            counts.episode_missing_time += 1;
            continue;
        };
        let episode = episode_from_amem(amem);
        amem_candidates.push(VectorEpisode {
            sort_ref: episode.reference.clone(),
            sort_episode_id: episode.episode_id.clone(),
            episode,
            at_nanos,
            namespace_id: namespace_id.clone(),
            vector: vector.clone(),
        });
    }
    let mut arev_candidates = Vec::new();
    if provider.on_prem() {
        for finding in &selected {
            let Some(vector) = descriptor_vectors.get(&finding.descriptor_sha256) else {
                continue;
            };
            let episode = episode_from_arev(finding);
            arev_candidates.push(VectorEpisode {
                sort_ref: episode.reference.clone(),
                sort_episode_id: episode.episode_id.clone(),
                episode,
                at_nanos: finding.at_nanos,
                namespace_id: namespace_id.clone(),
                vector: vector.clone(),
            });
        }
    }

    let all_candidates = amem_candidates
        .iter()
        .chain(&arev_candidates)
        .map(clone_vector_episode)
        .collect::<Vec<_>>();
    let (clusters, unsupported) = cluster_groups(&groups, &all_candidates, similarity_threshold);
    counts.unsupported_clusters += unsupported as u64;

    Ok(SkillMiningResult {
        namespace_id: Some(namespace.id()),
        similarity_threshold,
        counts,
        clusters,
    })
}

fn load_threshold(data_dir: &Path) -> Result<f64, SkillMiningError> {
    let file = match File::open(data_dir.join("config.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(DEFAULT_SIMILARITY_THRESHOLD);
        }
        Err(_) => return Err(SkillMiningError::Config),
    };
    let mut bytes = Vec::new();
    file.take((MAX_CONFIG_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| SkillMiningError::Config)?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(SkillMiningError::Config);
    }
    let config: SkillMinerConfig =
        serde_json::from_slice(&bytes).map_err(|_| SkillMiningError::Config)?;
    let threshold = config
        .skill_miner_similarity_threshold
        .unwrap_or(DEFAULT_SIMILARITY_THRESHOLD);
    if !threshold.is_finite() || !(0.0..=1.0).contains(&threshold) {
        return Err(SkillMiningError::Config);
    }
    Ok(threshold)
}

fn upstream_model_matches(expected: Option<&str>, actual: Option<&str>) -> bool {
    matches!((expected, actual), (Some(expected), Some(actual)) if !expected.trim().is_empty() && expected == actual)
}

fn require_upstream_model_pin(model: Option<&str>) -> Result<(), SkillMiningError> {
    if model.is_some_and(|model| !model.trim().is_empty()) {
        Ok(())
    } else {
        Err(SkillMiningError::Provider)
    }
}

fn select_arev_findings(
    inputs: &SkillMiningInputs,
    counts: &mut SkillMiningCounts,
) -> Vec<SelectedFinding> {
    let mut replay = BTreeMap::<FindingKey, FindingReplay>::new();
    for review in &inputs.arev_reviews {
        let Some(pr) = review.pr else {
            counts.arev_without_pr += 1;
            continue;
        };
        let Some(at_nanos) = parse_time(Some(&review.at)) else {
            counts.arev_missing_time += 1;
            continue;
        };
        let Ok(record) = serde_json::from_str::<crate::ingest::ArevRecordRow>(&review.row) else {
            counts.arev_invalid_rows += 1;
            continue;
        };
        if record.project_id != review.project
            || record.packet_id != review.packet_id
            || record.pr != Some(pr)
            || record.at != review.at
        {
            counts.arev_invalid_rows += 1;
            continue;
        }
        for finding in record.findings {
            if positional_id(&finding.id) {
                counts.arev_positional_ids += 1;
                continue;
            }
            let key = FindingKey {
                project: review.project.clone(),
                pr,
                finding_id: finding.id.clone(),
            };
            let state = replay.entry(key).or_default();
            let order = (
                at_nanos,
                review.content_sha256.clone(),
                review.packet_id.clone(),
            );
            if state
                .latest_record_order
                .as_ref()
                .is_none_or(|prior| order > *prior)
            {
                state.latest_record_order = Some(order);
                state.latest_record = Some(FindingSnapshot {
                    review: clone_review(review),
                    finding: finding.clone(),
                    at_nanos,
                });
            }
            state.dispositions.push(DispositionEvent {
                at_nanos,
                priority: 0,
                tie: format!("{}:{}", review.content_sha256, review.packet_id),
                disposition: finding.disposition,
            });
        }
    }
    for resolution in &inputs.arev_resolutions {
        let Some(pr) = resolution.pr else {
            counts.arev_without_pr += 1;
            continue;
        };
        if positional_id(&resolution.finding_id) {
            counts.arev_positional_ids += 1;
            continue;
        }
        let Some(at_nanos) = parse_time(Some(&resolution.at)) else {
            counts.arev_missing_time += 1;
            continue;
        };
        let key = FindingKey {
            project: resolution.project.clone(),
            pr,
            finding_id: resolution.finding_id.clone(),
        };
        replay
            .entry(key)
            .or_default()
            .dispositions
            .push(DispositionEvent {
                at_nanos,
                priority: 1,
                tie: format!("{}:{}", resolution.content_sha256, resolution.head_sha),
                disposition: resolution.disposition.clone(),
            });
    }

    replay
        .into_values()
        .filter_map(|mut state| {
            let record = state.latest_record.take()?;
            state.dispositions.sort_by(|left, right| {
                (left.at_nanos, left.priority, &left.tie).cmp(&(
                    right.at_nanos,
                    right.priority,
                    &right.tie,
                ))
            });
            let disposition = state.dispositions.last()?.disposition.as_str();
            if record.finding.severity != "blocking" || disposition != "fixed" {
                return None;
            }
            let descriptor = descriptor(&record.finding);
            if descriptor.trim().is_empty() {
                return None;
            }
            let descriptor_sha256 = format!("{:x}", Sha256::digest(descriptor.as_bytes()));
            Some(SelectedFinding {
                project: record.review.project,
                pr: record.review.pr.unwrap_or_default(),
                packet_id: record.review.packet_id,
                finding_id: record.finding.id,
                content_sha256: record.review.content_sha256,
                at: record.review.at,
                at_nanos: record.at_nanos,
                descriptor,
                descriptor_sha256,
            })
        })
        .collect()
}

fn positional_id(value: &str) -> bool {
    let mut chars = value.chars();
    chars
        .next()
        .is_some_and(|letter| letter.is_ascii_alphabetic())
        && chars.next().is_some_and(|digit| digit.is_ascii_digit())
        && chars.all(|digit| digit.is_ascii_digit())
}

fn descriptor(finding: &crate::ingest::ArevFinding) -> String {
    let id = finding
        .id
        .chars()
        .map(|character| {
            if character.is_alphanumeric() {
                character
            } else {
                ' '
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let mut value = format!("{}: {}", finding.pass.trim(), id);
    if let Some(path) = finding
        .path
        .as_deref()
        .filter(|path| !path.trim().is_empty())
    {
        value.push_str(" (");
        value.push_str(path.trim());
        value.push(')');
    }
    value
}

fn parse_time(value: Option<&str>) -> Option<i128> {
    OffsetDateTime::parse(value?, &Rfc3339)
        .ok()
        .map(|time| time.unix_timestamp_nanos())
}

fn clone_review(review: &SkillMiningArevReview) -> SkillMiningArevReview {
    SkillMiningArevReview {
        project: review.project.clone(),
        packet_id: review.packet_id.clone(),
        pr: review.pr,
        at: review.at.clone(),
        content_sha256: review.content_sha256.clone(),
        row: review.row.clone(),
    }
}

fn episode_from_amem(amem: &SkillMiningAmem) -> SkillMiningEpisode {
    SkillMiningEpisode {
        reference: format!("mem:{}", amem.entry_id),
        episode_id: format!("mem:{}:{}", amem.project, amem.entry_id),
        project: amem.project.clone(),
        content_sha256: amem.content_sha256.clone(),
        at: amem.authored_at.clone().unwrap_or_default(),
        task: amem.task.clone(),
        pr: None,
        privacy_tier: amem.privacy_tier,
        text: amem.body.clone(),
        source: SkillMiningSource::Amem {
            entry_id: amem.entry_id.clone(),
        },
    }
}

fn episode_from_arev(finding: &SelectedFinding) -> SkillMiningEpisode {
    SkillMiningEpisode {
        reference: format!("review:{}", finding.packet_id),
        episode_id: format!(
            "review:{}:{}:{}:{}",
            finding.project, finding.pr, finding.packet_id, finding.finding_id
        ),
        project: finding.project.clone(),
        content_sha256: finding.content_sha256.clone(),
        at: finding.at.clone(),
        task: None,
        pr: Some(finding.pr),
        privacy_tier: PrivacyTier::Private,
        text: finding.descriptor.clone(),
        source: SkillMiningSource::Arev {
            packet_id: finding.packet_id.clone(),
            finding_id: finding.finding_id.clone(),
        },
    }
}

fn clone_vector_episode(candidate: &VectorEpisode) -> VectorEpisode {
    VectorEpisode {
        episode: clone_episode(&candidate.episode),
        at_nanos: candidate.at_nanos,
        sort_ref: candidate.sort_ref.clone(),
        sort_episode_id: candidate.sort_episode_id.clone(),
        namespace_id: candidate.namespace_id.clone(),
        vector: candidate.vector.clone(),
    }
}

fn clone_episode(episode: &SkillMiningEpisode) -> SkillMiningEpisode {
    let source = match &episode.source {
        SkillMiningSource::Amem { entry_id } => SkillMiningSource::Amem {
            entry_id: entry_id.clone(),
        },
        SkillMiningSource::Arev {
            packet_id,
            finding_id,
        } => SkillMiningSource::Arev {
            packet_id: packet_id.clone(),
            finding_id: finding_id.clone(),
        },
    };
    SkillMiningEpisode {
        reference: episode.reference.clone(),
        episode_id: episode.episode_id.clone(),
        project: episode.project.clone(),
        content_sha256: episode.content_sha256.clone(),
        at: episode.at.clone(),
        task: episode.task.clone(),
        pr: episode.pr,
        privacy_tier: episode.privacy_tier,
        text: episode.text.clone(),
        source,
    }
}

fn cluster_group(
    group: &BTreeSet<LineageScope>,
    mut candidates: Vec<VectorEpisode>,
    threshold: f64,
) -> (Vec<SkillCluster>, usize) {
    candidates.sort_by(|left, right| {
        (left.at_nanos, &left.sort_ref, &left.sort_episode_id).cmp(&(
            right.at_nanos,
            &right.sort_ref,
            &right.sort_episode_id,
        ))
    });
    let mut clusters = Vec::<Vec<VectorEpisode>>::new();
    for candidate in candidates {
        let cluster = clusters.iter_mut().find(|cluster| {
            let seed = &cluster[0];
            seed.namespace_id == candidate.namespace_id
                && similarity(&seed.vector, &candidate.vector)
                    .is_some_and(|score| score >= threshold)
        });
        if let Some(cluster) = cluster {
            cluster.push(candidate);
        } else {
            clusters.push(vec![candidate]);
        }
    }
    let group_scopes = group.iter().cloned().collect::<Vec<_>>();
    let mut supported = Vec::new();
    let mut unsupported = 0;
    for cluster in clusters {
        let mut tasks = BTreeSet::new();
        let mut prs = BTreeSet::new();
        for candidate in &cluster {
            if let Some(task) = candidate.episode.task.as_ref() {
                tasks.insert((candidate.episode.project.clone(), task.clone()));
            }
            if let Some(pr) = candidate.episode.pr {
                prs.insert((candidate.episode.project.clone(), pr));
            }
        }
        if cluster.len() < 3 || (tasks.len() < 2 && prs.len() < 2) {
            unsupported += 1;
            continue;
        }
        let seed_ref = cluster[0].episode.episode_id.clone();
        let episodes = cluster
            .into_iter()
            .map(|candidate| candidate.episode)
            .collect::<Vec<_>>();
        supported.push(SkillCluster {
            group_scopes: group_scopes.clone(),
            seed_ref,
            support: SkillClusterSupport {
                episodes: episodes.len(),
                tasks: tasks.len(),
                prs: prs.len(),
            },
            episodes,
        });
    }
    (supported, unsupported)
}

fn cluster_groups(
    groups: &[BTreeSet<LineageScope>],
    candidates: &[VectorEpisode],
    threshold: f64,
) -> (Vec<SkillCluster>, usize) {
    let mut clusters = Vec::new();
    let mut unsupported = 0;
    for group in groups {
        let projects = group
            .iter()
            .filter(|scope| scope.kind == ScopeKind::Project)
            .map(|scope| scope.id.as_str())
            .collect::<BTreeSet<_>>();
        let episodes = candidates
            .iter()
            .filter(|candidate| projects.contains(candidate.episode.project.as_str()))
            .map(clone_vector_episode)
            .collect();
        let (group_clusters, group_unsupported) = cluster_group(group, episodes, threshold);
        clusters.extend(group_clusters);
        unsupported += group_unsupported;
    }
    (clusters, unsupported)
}

fn similarity(left: &[f32], right: &[f32]) -> Option<f64> {
    if left.len() != right.len() {
        return None;
    }
    let dot: f64 = left
        .iter()
        .zip(right)
        .map(|(left, right)| f64::from(*left) * f64::from(*right))
        .sum();
    dot.is_finite().then_some(dot)
}

#[cfg(test)]
mod tests;

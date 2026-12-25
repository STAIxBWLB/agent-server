//! Storage contract shared by the server and CLI.

mod adec;
mod ahub;
mod ahub_execution;
mod ares;
mod arev;
mod capture;
pub use capture::*;

/// Authored amem fields stored beside an indexed entry.
#[derive(Clone, Copy, Debug)]
pub struct AmemNote<'a> {
    pub authored_at: &'a str,
    pub kind: Option<&'a str>,
    pub task: Option<&'a str>,
}

mod embedding;
mod hygiene;
mod index_maintenance;
mod ingest;
mod llm;
#[cfg(feature = "postgres")]
pub mod migrate;
mod ops;
#[cfg(feature = "postgres")]
mod postgres;
mod proposals;
mod skill_candidates;
mod skill_mining;
pub mod sqlite;
mod vault;
mod vmem_enrichment;

pub use asrv_index::lineage::{LineageEdge, LineageGraph, LineageNode, LineageScope, ScopeKind};

pub use adec::{
    AdecConflict, AdecCursorAdvance, AdecIngest, AdecOutcome, AdecProposal, AdecShadow,
};
pub use ahub::{
    AhubConflict, AhubCursorAdvance, AhubDigestRow, AhubEvent, AhubIngest, AhubLoss, AhubRouteKey,
    AhubTaskKey, DatasetSnapshot,
};
pub use ahub_execution::{
    AhubExecution, AhubExecutionIngest, ahub_execution_source, valid_execution_cursor,
    valid_execution_project,
};
pub use ares::{
    AresConflict, AresCursorAdvance, AresReport, AresRow, AresSnapshot, AresStoredRow,
    StudyTakeover, StudyUnclaimed, valid_ares_cursor, valid_study_id,
};
pub use arev::{ArevConflict, ArevCursorAdvance, ArevIngest, ArevResolution, ArevReview};
pub use asrv_index::{
    EmbeddingNamespace, IndexError, IndexItem, ItemKey, ItemScope, ItemVector, PrivacyTier,
    PutReport, SchemaTooNew, SearchFilter, SearchHit,
};
pub use embedding::{
    EMBED_BATCH, EmbeddingCandidate, EmbeddingItemFailure, EmbeddingOutcome, EmbeddingProgress,
    EmbeddingResult, EmbeddingStage, EmbeddingStageError, EmbeddingSwitchError,
};
pub use hygiene::{AMEM_HYGIENE, HygieneEntry, HygienePair, HygieneScan};
pub use index_maintenance::{
    AmemReconcile, AmemReconcileScope, IndexDelete, ReconcileConflict, RescreenReport,
};
pub use ingest::{
    IngestCursor, IngestReport, IngestRevisionConflict, SearchDetails, VectorDelta, VmemIngest,
    valid_vmem_stem,
};
pub use llm::{LlmTaskClass, LlmUsage, LlmUsageStatus};
pub use ops::{
    JobRetry, NamespaceCoverage, RETRY_ATTEMPTS, RETRY_EXHAUSTED, UsageSummary, utc_month_start,
};
#[cfg(feature = "postgres")]
pub use postgres::{PostgresStorageBackend, StorageError};
pub use proposals::*;
pub use skill_candidates::{
    MAX_SKILL_CANDIDATE_PAGE, MAX_SKILL_CANDIDATE_SOURCES, NewSkillCandidate, NewSkillCandidateJob,
    SKILL_MINER, SkillCandidate, SkillCandidateJob, SkillCandidateKind, SkillCandidateProducer,
    SkillCandidateSource, SkillCandidateSourceKind, SkillCandidateStatus,
    skill_candidate_group_sha256, skill_candidate_supports_rule,
};
pub use skill_mining::{
    ArevDescriptorVector, SkillMiningAmem, SkillMiningArevResolution, SkillMiningArevReview,
    SkillMiningInputs,
};
pub use sqlite::SqliteStorageBackend;
pub use vault::{VaultOwnershipError, VaultTakeover};
pub use vmem_enrichment::{
    MAX_TOTAL_ATTEMPTS, VMEM_ENRICH, VmemEnrichmentInput, VmemEnrichmentRecipe,
};

use std::{error::Error, path::Path, time::Duration};

pub type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

/// Rejected `extend_job_lease` duration: zero, fractional seconds, or past `i64` time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseDurationError;

impl std::fmt::Display for LeaseDurationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid lease duration: use a whole, nonzero number of seconds whose deadline fits a signed 64-bit Unix timestamp")
    }
}

impl Error for LeaseDurationError {}

/// Lease deadline for `extend_job_lease`, never silently truncated or saturated.
pub(crate) fn lease_deadline(now: i64, lease_for: Duration) -> Result<i64> {
    if lease_for.is_zero() || lease_for.subsec_nanos() != 0 {
        return Err(Box::new(LeaseDurationError));
    }
    i64::try_from(lease_for.as_secs())
        .ok()
        .and_then(|secs| now.checked_add(secs))
        .ok_or_else(|| Box::new(LeaseDurationError) as _)
}

/// What a lease-fenced finish committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobFinish {
    Completed,
    /// The job has more work and was queued again.
    Requeued,
    /// The lease expired or was superseded, so nothing was written.
    LeaseLost,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Stats {
    pub schema_version: u32,
    pub machine_count: u64,
    pub storage_size_bytes: u64,
    pub jobs: JobCounts,
}

#[derive(Debug, PartialEq, Eq)]
pub struct JobCounts {
    pub queued: u64,
    pub leased: u64,
    pub failed: u64,
    pub dead_letter: u64,
    /// Enrichment and hygiene jobs that spent the whole retry budget (a terminal failure).
    pub retry_exhausted: u64,
}

pub struct MachineMeta<'a> {
    pub machine_id: &'a str,
    pub last_seen_at: i64,
}

pub struct NewJob<'a> {
    pub dedupe_key: &'a str,
    pub kind: &'a str,
    pub max_attempts: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobLease {
    pub id: i64,
    pub kind: String,
    pub attempt: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct DeadLetter {
    pub id: i64,
    pub kind: String,
    pub attempts: u32,
    pub error: JobErrorClass,
    /// The job spent its attempt budget (`attempts >= max_attempts`).
    pub exhausted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobErrorClass {
    UnsupportedKind,
    LeaseExpired,
    Transient,
    EmbeddingConfig,
    EmbeddingClient,
    EmbeddingResponse,
    EmbeddingTransient,
    ProviderModelMismatch,
    EnrichmentInput,
    EnrichmentResponse,
    EnrichmentConfig,
    EnrichmentAuth,
}

#[derive(Debug)]
pub enum LineageLookup {
    Found(LineageGraph),
    Missing,
    Ambiguous,
}

pub trait StorageBackend: Send + Sync {
    fn open(data_dir: &Path) -> Result<Self>
    where
        Self: Sized;
    fn close(self) -> Result<()>
    where
        Self: Sized;
    fn ping(&self) -> Result<u32>;
    fn stats(&self) -> Result<Stats>;
    /// Whether this deployment has created a relay `rooms.db` before.
    fn room_store_marked(&self) -> Result<bool>;
    /// Records that a relay `rooms.db` exists for this deployment. Idempotent.
    fn mark_room_store(&self, now: i64) -> Result<()>;
    fn backup(&self, destination: &Path) -> Result<()>;

    fn upsert_lineage_edge(&self, edge: &LineageEdge) -> Result<()>;
    fn delete_lineage_edge(&self, edge: &LineageEdge) -> Result<()>;
    fn lineage(
        &self,
        reference: &str,
        groups: &[std::collections::BTreeSet<LineageScope>],
        extra: &[LineageScope],
    ) -> Result<LineageLookup>;

    fn record_llm_usage(&self, entry: &LlmUsage) -> Result<()>;
    fn llm_usage_for_job(&self, job_id: i64) -> Result<Vec<LlmUsage>>;
    fn llm_tokens_for_month(&self, provider: &str, now: i64) -> Result<u64>;

    fn ingest_capture(&self, session: &CaptureSession, now: i64) -> Result<bool>;
    fn distill_input(&self, lease: &JobLease, now: i64) -> Result<Option<CaptureSession>>;
    fn finish_distill(
        &self,
        lease: &JobLease,
        proposals: &[NewProposal],
        now: i64,
    ) -> Result<JobFinish>;
    fn insert_proposal(&self, proposal: &NewProposal) -> Result<i64>;
    fn list_proposals(&self, query: &ProposalQuery) -> Result<ProposalPage>;
    fn ack_proposal(&self, id: i64, ack: &ProposalAck) -> Result<Proposal>;
    fn ack_stale_proposals(&self, target: ProposalTarget, scope: &str) -> Result<u64>;

    fn queue_vmem_enrichment(&self, recipe: &VmemEnrichmentRecipe<'_>, now: i64) -> Result<()>;
    fn vmem_enrichment_input(
        &self,
        lease: &JobLease,
        now: i64,
    ) -> Result<Option<VmemEnrichmentInput>>;
    fn vmem_current_hash(&self, vault: &str, stem: &str) -> Result<Option<String>>;
    fn finish_vmem_enrichment(
        &self,
        lease: &JobLease,
        drafts: &[NewProposal],
        now: i64,
    ) -> Result<JobFinish>;

    fn delete_indexed(&self, request: &IndexDelete) -> Result<usize>;
    fn delete_vault_as_machine(&self, request: &IndexDelete, machine: &str) -> Result<usize>;
    fn take_over_vault(&self, vault: &str, machine: &str, now: i64) -> Result<VaultTakeover>;
    fn rescreen_indexed(&self, policy: &asrv_index::ScreenPolicy) -> Result<RescreenReport>;
    fn begin_amem_reconcile(&self, machine: &str, project: &str) -> Result<i64>;
    fn reconcile_amem(&self, manifest: &AmemReconcile) -> Result<usize>;

    fn ingest_amem(&self, items: &[IndexItem<'_>], now: i64) -> Result<IngestReport> {
        self.ingest_amem_with_times(items, &[], now)
    }
    fn ingest_amem_with_times(
        &self,
        items: &[IndexItem<'_>],
        authored: &[&str],
        now: i64,
    ) -> Result<IngestReport> {
        let notes: Vec<_> = authored
            .iter()
            .map(|authored_at| AmemNote {
                authored_at,
                kind: None,
                task: None,
            })
            .collect();
        self.ingest_amem_notes(items, &notes, now)
    }
    /// Ingest amem items with their authored fields. A deduplicated or
    /// tier-raised entry fills a stored NULL field and never overwrites one.
    fn ingest_amem_notes(
        &self,
        items: &[IndexItem<'_>],
        notes: &[AmemNote<'_>],
        now: i64,
    ) -> Result<IngestReport>;
    fn scan_amem_hygiene(&self, recipe: &str, after: i64, now: i64) -> Result<HygieneScan>;
    fn amem_hygiene_input(&self, lease: &JobLease, now: i64) -> Result<Option<HygienePair>>;
    fn finish_amem_hygiene(
        &self,
        lease: &JobLease,
        drafts: &[NewProposal],
        now: i64,
    ) -> Result<JobFinish>;
    fn skill_mining_inputs(
        &self,
        projects: &[String],
        namespace: &EmbeddingNamespace<'_>,
    ) -> Result<SkillMiningInputs>;
    fn arev_descriptor_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        descriptor_hashes: &[String],
    ) -> Result<Vec<ArevDescriptorVector>>;
    fn put_arev_descriptor_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[ArevDescriptorVector],
    ) -> Result<()>;
    fn queue_skill_candidate_job(
        &self,
        job: &NewSkillCandidateJob,
        now: i64,
    ) -> Result<Option<i64>>;
    fn skill_candidate_job_input(
        &self,
        lease: &JobLease,
        now: i64,
    ) -> Result<Option<SkillCandidateJob>>;
    fn finish_skill_candidate_job(
        &self,
        lease: &JobLease,
        candidate: Option<&NewSkillCandidate>,
        now: i64,
    ) -> Result<JobFinish>;
    fn list_skill_candidates(&self, limit: u32) -> Result<Vec<SkillCandidate>>;
    fn list_skill_candidates_for_group(
        &self,
        group_sha256: &str,
        after_id: Option<&str>,
    ) -> Result<Vec<SkillCandidate>>;
    fn decide_skill_candidate(
        &self,
        id: &str,
        status: SkillCandidateStatus,
        now: i64,
    ) -> Result<Option<SkillCandidate>>;

    fn ingest_vmem(&self, batch: VmemIngest<'_>, now: i64) -> Result<IngestReport>;
    fn ingest_cursors(&self, machine_id: &str) -> Result<Vec<IngestCursor>>;
    fn vmem_hashes(&self, vault_id: &str) -> Result<Vec<(String, String)>>;
    fn enrichment_delta(
        &self,
        vault: &str,
        namespace: &str,
        since: i64,
        limit: u32,
    ) -> Result<Vec<VectorDelta>>;
    fn search_details(&self, key: &ItemKey, hash: &str) -> Result<Option<SearchDetails>>;
    fn active_embedding_stage(&self) -> Result<Option<EmbeddingStage>>;

    fn upsert_items(&self, items: &[IndexItem<'_>]) -> Result<()>;
    fn put_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[ItemVector<'_>],
    ) -> Result<PutReport>;
    fn lexical_search(
        &self,
        query: &str,
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>>;
    fn vector_search(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        query: &[f32],
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>>;

    fn stage_embedding(&self, stage: &EmbeddingStage, now: i64) -> Result<i64>;
    fn embedding_stage(&self, job_id: i64) -> Result<Option<EmbeddingStage>>;
    fn embedding_candidates(
        &self,
        stage: &EmbeddingStage,
        limit: u32,
    ) -> Result<Vec<EmbeddingCandidate>>;
    fn finish_embedding_batch(
        &self,
        lease: &JobLease,
        namespace: &EmbeddingNamespace<'_>,
        results: &[EmbeddingResult<'_>],
        now: i64,
    ) -> Result<JobFinish>;
    fn embedding_progress(&self, namespace_id: &str) -> Result<EmbeddingProgress>;
    fn switch_embedding(&self, namespace_id: &str) -> Result<EmbeddingProgress>;
    fn active_embedding_namespace(&self) -> Result<Option<String>>;

    fn upsert_machine(&self, meta: MachineMeta<'_>) -> Result<()>;
    fn get_cursor(&self, machine_id: &str, stream: &str, scope_id: &str) -> Result<Option<u64>>;
    fn advance_cursor(
        &self,
        machine_id: &str,
        stream: &str,
        scope_id: &str,
        cursor: u64,
    ) -> Result<()>;

    /// Return the durable job ID, including on repeated submissions of the same key.
    fn enqueue_job(&self, job: NewJob<'_>, now: i64) -> Result<i64>;
    /// Lease the next eligible job using Unix-second timestamps.
    fn lease_next_job(&self, now: i64, lease_for: Duration) -> Result<Option<JobLease>> {
        self.lease_worker_job(now, lease_for, true)
    }
    /// Prefer ready embedding work. Skip enrichment while its provider is unavailable.
    fn lease_worker_job(
        &self,
        now: i64,
        lease_for: Duration,
        allow_vmem: bool,
    ) -> Result<Option<JobLease>> {
        self.lease_configured_job(now, lease_for, allow_vmem, false)
    }
    fn lease_configured_job(
        &self,
        now: i64,
        lease_for: Duration,
        allow_vmem: bool,
        allow_hygiene: bool,
    ) -> Result<Option<JobLease>> {
        self.lease_enrichment_job(now, lease_for, allow_vmem, allow_hygiene, false, false)
    }
    fn lease_enrichment_job(
        &self,
        now: i64,
        lease_for: Duration,
        allow_vmem: bool,
        allow_hygiene: bool,
        allow_distill: bool,
        allow_skill_miner: bool,
    ) -> Result<Option<JobLease>>;
    /// Clamp enrichment and hygiene retry budgets persisted by older versions to the total
    /// attempt ceiling. Run once at server start; returns the number of rows changed.
    fn normalize_retry_budgets(&self) -> Result<u64>;
    /// Lengthen a held lease, never shorten it. Return false if it has expired or been superseded.
    fn extend_job_lease(&self, lease: &JobLease, now: i64, lease_for: Duration) -> Result<bool>;
    /// Return false if this lease has expired or been superseded.
    fn complete_job(&self, lease: &JobLease, now: i64) -> Result<bool>;
    /// Return false if this lease has expired or been superseded.
    fn fail_job(&self, lease: &JobLease, now: i64, error: JobErrorClass) -> Result<bool>;
    fn list_dead_letter_jobs(&self, limit: u32) -> Result<Vec<DeadLetter>>;
    /// Dead-lettered jobs per last error class and whether the attempt budget was spent,
    /// for status reporting.
    fn dead_letter_classes(&self) -> Result<Vec<(JobErrorClass, bool, u64)>>;
    /// Queue a dead-lettered job again with `RETRY_ATTEMPTS` more attempts, keeping its
    /// attempt counter so stale leases stay fenced. Enrichment and hygiene jobs never pass
    /// the total attempt ceiling.
    fn retry_dead_letter_job(&self, id: i64, now: i64) -> Result<JobRetry>;
    /// Coverage of every staged embedding namespace, ordered by namespace ID.
    fn embedding_coverage(&self) -> Result<Vec<NamespaceCoverage>>;
    /// LLM usage recorded at or after `since`, grouped by provider, model, task class and status.
    fn llm_usage_summary(&self, since: i64) -> Result<Vec<UsageSummary>>;

    /// Store text-free arev export rows and, when given, move the upstream cursor in the
    /// same write. Fails with `ArevConflict` on a changed row or a moved cursor.
    fn ingest_arev(&self, batch: &ArevIngest<'_>, now: i64) -> Result<IngestReport>;
    /// The upstream cursor last stored for `(machine_id, source)`.
    fn arev_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>>;

    /// Store content-free ahub event rows and, when given, move the upstream cursor in
    /// the same write. Fails with `AhubConflict` on a changed row or a moved cursor.
    fn ingest_ahub(&self, batch: &AhubIngest<'_>, now: i64) -> Result<IngestReport>;
    /// Store execution evidence rows and, when given, move their cursor in the same write.
    /// The cursor is read with `ahub_cursor` under `ahub_execution_source`. Fails with
    /// `AhubConflict` on a changed row, a reused attempt or a moved cursor.
    fn ingest_ahub_executions(
        &self,
        batch: &AhubExecutionIngest<'_>,
        now: i64,
    ) -> Result<IngestReport>;
    /// The upstream cursor last stored for `(machine_id, source)`.
    fn ahub_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>>;
    /// At most `limit` of one project's rows of the given kinds, in byte order within
    /// each event epoch, after the epoch and offset of the previous page's last row.
    fn ahub_kind_page(
        &self,
        project_id: &str,
        kinds: &[&str],
        after: Option<(&str, i64)>,
        limit: usize,
    ) -> Result<Vec<AhubDigestRow>>;
    /// Inclusive oldest readable and current committed revisions. Check both
    /// bounds around every page so compaction can never publish a mixed page.
    fn adec_dataset_window(&self, project: &str) -> Result<(i64, i64)>;
    fn adec_dataset_revision(&self, project: &str) -> Result<i64> {
        Ok(self.adec_dataset_window(project)?.1)
    }
    /// All claims with an ADEc ID, including ineligible and duplicate claims.
    fn ahub_route_page(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        after: Option<&AhubRouteKey>,
        limit: usize,
    ) -> Result<Vec<AhubDigestRow>>;
    /// Read the task's complete stream in offset slices, starting after -1.
    fn ahub_task_page(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        key: &AhubTaskKey,
        after: i64,
        limit: usize,
    ) -> Result<Vec<AhubDigestRow>>;
    /// Greatest exclusive loss end for a single stream, or zero for no losses.
    fn ahub_loss_end(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        machine: &str,
        epoch: &str,
    ) -> Result<u64>;
    /// Permanent loss ranges paired with their machine, scoped to one project.
    fn ahub_losses(&self, project_id: &str) -> Result<Vec<(String, AhubLoss)>>;

    /// Store content-free adec shadow rows and, when given, move the upstream cursor in
    /// the same write. Fails with `AdecConflict` on changed content or a moved cursor.
    fn ingest_adec(&self, batch: &AdecIngest<'_>, now: i64) -> Result<IngestReport>;
    /// The upstream cursor last stored for `(machine_id, source)`.
    fn adec_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>>;
    /// The stored content-free view of one shadow.
    fn adec_shadow(&self, machine_id: &str, shadow_id: &str) -> Result<Option<AdecShadow>>;

    /// Proposal and outcome visible in the specified project at the pinned revision.
    fn adec_shadow_at(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        machine_id: &str,
        shadow_id: &str,
    ) -> Result<Option<crate::AdecShadow>>;

    /// Replace every stored row of one ares study with a complete snapshot and, when
    /// given, move the upstream cursor in the same write. Rows absent from the snapshot
    /// are deleted. Fails with `AresConflict` on a moved cursor.
    fn ingest_ares(&self, batch: &AresSnapshot<'_>, now: i64) -> Result<AresReport>;
    /// Transfer ownership, clear the collector binding, and record the change.
    fn take_over_study(&self, study_id: &str, machine_id: &str, now: i64) -> Result<StudyTakeover>;
    /// The revision reserved for the destination machine before its first push.
    fn ares_pending_revision(&self, study_id: &str, machine_id: &str) -> Result<Option<i64>>;
    /// The upstream cursor last stored for `(machine_id, source)`.
    fn ares_cursor(&self, machine_id: &str, source: &str) -> Result<Option<(String, i64)>>;
    /// The stored rows of one study, ordered by type and key.
    fn ares_rows(&self, study_id: &str) -> Result<Vec<AresStoredRow>>;
}

#[cfg(test)]
#[path = "../tests/suite/legacy_vault.rs"]
mod legacy_vault;

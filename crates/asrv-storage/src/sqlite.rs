mod adec;
mod ahub;
mod ahub_execution;
mod ares;
mod arev;
mod embedding;
#[cfg(feature = "postgres")]
pub(crate) mod export;
mod hygiene;
mod index_maintenance;
mod ingest;
mod lineage;
mod llm;
use crate::LineageLookup;
mod capture;
#[cfg(test)]
mod migration_tests;
mod proposals;
pub mod rooms;
mod skill_candidates;
mod skill_mining;
mod vault;
mod vmem_enrichment;

use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::{Mutex, MutexGuard},
    time::Duration,
};

use crate::{
    IngestCursor, IngestReport, ItemKey, NewProposal, Proposal, ProposalAck, ProposalError,
    ProposalPage, ProposalQuery, ProposalTarget, SearchDetails, VectorDelta, VmemIngest,
};

use asrv_index::{CJK_LEXICAL_SCHEMA, HYBRID_SCHEMA, HybridIndex};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use crate::{
    DeadLetter, EmbeddingCandidate, EmbeddingNamespace, EmbeddingProgress, EmbeddingResult,
    EmbeddingStage, IndexItem, ItemVector, JobCounts, JobErrorClass, JobLease, LlmUsage,
    MachineMeta, NewJob, PutReport, Result, SearchFilter, SearchHit, Stats, StorageBackend,
};

/// Records that this deployment created a relay room store, so a restore that omits
/// `rooms.db` can be refused instead of silently starting an empty one.
const ROOM_STORE_MARKER_SCHEMA: &str = "
CREATE TABLE room_store_marker (
    id INTEGER PRIMARY KEY NOT NULL CHECK (id = 1),
    created_at INTEGER NOT NULL
) STRICT;
";

const MIGRATIONS: &[&str] = &[
    "
CREATE TABLE machines (
    machine_id TEXT PRIMARY KEY NOT NULL,
    last_seen_at INTEGER NOT NULL
) STRICT;
CREATE TABLE cursors (
    machine_id TEXT NOT NULL REFERENCES machines(machine_id),
    stream TEXT NOT NULL,
    scope_id TEXT NOT NULL,
    position BLOB NOT NULL CHECK (length(position) = 8),
    PRIMARY KEY (machine_id, stream, scope_id)
) STRICT;
CREATE TABLE jobs (
    id INTEGER PRIMARY KEY,
    dedupe_key TEXT UNIQUE NOT NULL,
    kind TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('queued', 'leased', 'completed', 'failed', 'dead_letter')),
    available_at INTEGER NOT NULL,
    leased_until INTEGER,
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0 AND attempts <= max_attempts),
    error_class TEXT CHECK (error_class IN ('unsupported_kind', 'lease_expired', 'transient')),
    CHECK ((state = 'leased') = (leased_until IS NOT NULL))
) STRICT;
CREATE INDEX jobs_available ON jobs (state, available_at, id);
CREATE INDEX jobs_leased_until ON jobs (leased_until) WHERE state = 'leased';
",
    HYBRID_SCHEMA,
    embedding::SCHEMA,
    ingest::SCHEMA,
    "DROP TABLE vmem_tombstones;",
    llm::SCHEMA,
    proposals::SCHEMA,
    vmem_enrichment::SCHEMA,
    index_maintenance::SCHEMA,
    lineage::SCHEMA,
    hygiene::SCHEMA,
    CJK_LEXICAL_SCHEMA,
    vault::SCHEMA,
    llm::ATTEMPT_TIMES,
    proposals::LIFECYCLE_SCHEMA,
    arev::SCHEMA,
    "ALTER TABLE proposals ADD COLUMN privacy_tier TEXT
        GENERATED ALWAYS AS (json_extract(draft, '$.privacyTier')) VIRTUAL
        CHECK (privacy_tier IS NULL OR
            (target = 'amem' AND privacy_tier IN ('public', 'private', 'pii')));",
    adec::SCHEMA,
    include_str!("sqlite/capture_proposals.sql"),
    ares::SCHEMA,
    ares::TAKEOVER_SCHEMA,
    ROOM_STORE_MARKER_SCHEMA,
    ahub::SCHEMA,
    hygiene::KIND_TASK_SCHEMA,
    skill_mining::SCHEMA,
    llm::SKILL_MINER_TASK,
    skill_candidates::SCHEMA,
    ahub::LOSS_SCHEMA,
    ahub::PAGING_SCHEMA,
    ahub::SNAPSHOT_SCHEMA,
    ahub_execution::SCHEMA,
];

pub struct SqliteStorageBackend {
    path: PathBuf,
    connection: Mutex<Connection>,
}

impl SqliteStorageBackend {
    pub fn open(data_dir: &Path) -> Result<Self> {
        <Self as StorageBackend>::open(data_dir)
    }

    pub fn backup_read_only(data_dir: &Path, destination: &Path) -> Result<()> {
        backup_file(&data_dir.join("server.db"), destination)
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>> {
        self.connection
            .lock()
            .map_err(|_| io::Error::other("SQLite connection lock is poisoned").into())
    }
}

fn backup_file(source: &Path, destination: &Path) -> Result<()> {
    asrv_index::backup_read_only(source, destination, u32::try_from(MIGRATIONS.len())?)
}

impl StorageBackend for SqliteStorageBackend {
    fn open(data_dir: &Path) -> Result<Self> {
        fs::create_dir_all(data_dir)?;
        let path = data_dir.join("server.db");
        let connection =
            asrv_index::open_with_migrations(&path, MIGRATIONS).map_err(|error| match error {
                asrv_index::MigrationError::SchemaTooNew(error) => Box::new(error),
                asrv_index::MigrationError::Sqlite(error) => {
                    Box::new(error) as Box<dyn std::error::Error + Send + Sync>
                }
            })?;
        Ok(Self {
            path,
            connection: Mutex::new(connection),
        })
    }

    fn close(self) -> Result<()> {
        self.connection
            .into_inner()
            .map_err(|_| io::Error::other("SQLite connection lock is poisoned"))?
            .close()
            .map_err(|(_, error)| error.into())
    }

    fn ping(&self) -> Result<u32> {
        let connection = self.lock()?;
        Ok(asrv_index::schema_version(&connection)?)
    }

    fn room_store_marked(&self) -> Result<bool> {
        let connection = self.lock()?;
        Ok(connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM room_store_marker)",
            [],
            |row| row.get(0),
        )?)
    }

    fn mark_room_store(&self, now: i64) -> Result<()> {
        let connection = self.lock()?;
        connection.execute(
            "INSERT INTO room_store_marker (id, created_at) VALUES (1, ?1) ON CONFLICT (id) DO NOTHING",
            [now],
        )?;
        Ok(())
    }

    fn stats(&self) -> Result<Stats> {
        let connection = self.lock()?;
        let storage_size_bytes = fs::metadata(&self.path)?.len()
            + match fs::metadata(self.path.with_file_name("server.db-wal")) {
                Ok(metadata) => metadata.len(),
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
                Err(error) => return Err(error.into()),
            };
        Ok(connection.query_row(
            "SELECT (SELECT user_version FROM pragma_user_version),
                    (SELECT COUNT(*) FROM machines),
                    COUNT(*) FILTER (WHERE state = 'queued'),
                    COUNT(*) FILTER (WHERE state = 'leased'),
                    COUNT(*) FILTER (WHERE state = 'failed'),
                    COUNT(*) FILTER (WHERE state = 'dead_letter'),
                    COUNT(*) FILTER (WHERE state = 'dead_letter' AND kind IN (?1, ?2, ?4, ?5) AND attempts >= ?3)
             FROM jobs",
            params![crate::VMEM_ENRICH, crate::AMEM_HYGIENE, crate::MAX_TOTAL_ATTEMPTS, crate::DISTILL_SESSION, crate::SKILL_MINER],
            |row| {
                // SQLite COUNT returns a nonnegative signed integer.
                Ok(Stats {
                    schema_version: row.get(0)?,
                    machine_count: row.get::<_, i64>(1)? as u64,
                    storage_size_bytes,
                    jobs: JobCounts {
                        queued: row.get::<_, i64>(2)? as u64,
                        leased: row.get::<_, i64>(3)? as u64,
                        failed: row.get::<_, i64>(4)? as u64,
                        dead_letter: row.get::<_, i64>(5)? as u64,
                        retry_exhausted: row.get::<_, i64>(6)? as u64,
                    },
                })
            },
        )?)
    }

    fn backup(&self, destination: &Path) -> Result<()> {
        // A separate connection lets this backend continue serving while SQLite makes the snapshot.
        backup_file(&self.path, destination)
    }

    fn upsert_lineage_edge(&self, edge: &crate::LineageEdge) -> Result<()> {
        lineage::upsert(&mut *self.lock()?, edge)
    }

    fn delete_lineage_edge(&self, edge: &crate::LineageEdge) -> Result<()> {
        lineage::delete(&*self.lock()?, edge)
    }

    fn lineage(
        &self,
        reference: &str,
        groups: &[std::collections::BTreeSet<crate::LineageScope>],
        extra: &[crate::LineageScope],
    ) -> Result<LineageLookup> {
        lineage::lookup(&mut *self.lock()?, reference, groups, extra)
    }

    fn record_llm_usage(&self, entry: &LlmUsage) -> Result<()> {
        let db = self.lock()?;
        llm::record_usage(&db, entry)
    }

    fn llm_usage_for_job(&self, job_id: i64) -> Result<Vec<LlmUsage>> {
        let db = self.lock()?;
        llm::usage_for_job(&db, job_id)
    }
    fn llm_tokens_for_month(&self, provider: &str, now: i64) -> Result<u64> {
        let db = self.lock()?;
        llm::tokens_for_month(&db, provider, now)
    }

    fn ingest_capture(&self, session: &crate::CaptureSession, now: i64) -> Result<bool> {
        capture::ingest(&mut *self.lock()?, session, now)
    }

    fn distill_input(&self, lease: &JobLease, now: i64) -> Result<Option<crate::CaptureSession>> {
        capture::input(&*self.lock()?, lease, now)
    }

    fn finish_distill(
        &self,
        lease: &JobLease,
        proposals: &[NewProposal],
        now: i64,
    ) -> Result<crate::JobFinish> {
        capture::finish(&mut *self.lock()?, lease, proposals, now)
    }

    fn insert_proposal(&self, proposal: &NewProposal) -> Result<i64> {
        let mut db = self.lock()?;
        proposals::insert(&mut db, proposal)
    }

    fn list_proposals(&self, query: &ProposalQuery) -> Result<ProposalPage> {
        let db = self.lock()?;
        proposals::list(&db, query)
    }

    fn ack_stale_proposals(&self, target: ProposalTarget, scope: &str) -> Result<u64> {
        if !target.valid_scope(scope) {
            return Err(ProposalError::Invalid.into());
        }
        let mut db = self.lock()?;
        proposals::ack_stale(&mut db, target, scope)
    }

    fn ack_proposal(&self, id: i64, ack: &ProposalAck) -> Result<Proposal> {
        let mut db = self.lock()?;
        proposals::ack(&mut db, id, ack)
    }

    fn queue_vmem_enrichment(
        &self,
        recipe: &crate::VmemEnrichmentRecipe<'_>,
        now: i64,
    ) -> Result<()> {
        let mut db = self.lock()?;
        vmem_enrichment::queue(&mut db, recipe, now)
    }

    fn vmem_enrichment_input(
        &self,
        lease: &JobLease,
        now: i64,
    ) -> Result<Option<crate::VmemEnrichmentInput>> {
        let db = self.lock()?;
        vmem_enrichment::input(&db, lease, now)
    }

    fn vmem_current_hash(&self, vault: &str, stem: &str) -> Result<Option<String>> {
        Ok(self
            .lock()?
            .query_row(
                "SELECT content_sha256 FROM vmem_notes WHERE vault_id=?1 AND stem=?2",
                params![vault, stem],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn finish_vmem_enrichment(
        &self,
        lease: &JobLease,
        drafts: &[NewProposal],
        now: i64,
    ) -> Result<crate::JobFinish> {
        let mut db = self.lock()?;
        vmem_enrichment::finish(&mut db, lease, drafts, now)
    }

    fn delete_indexed(&self, request: &crate::IndexDelete) -> Result<usize> {
        let mut db = self.lock()?;
        index_maintenance::delete(&mut db, request)
    }

    fn delete_vault_as_machine(
        &self,
        request: &crate::IndexDelete,
        machine: &str,
    ) -> Result<usize> {
        if request.target != crate::ProposalTarget::Vmem {
            return Err(crate::VaultOwnershipError::WrongMachine.into());
        }
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        vault::authorize(&tx, &request.scope, machine)?;
        let removed = index_maintenance::delete_in_transaction(&tx, request)?;
        tx.commit()?;
        Ok(removed)
    }

    fn take_over_vault(
        &self,
        vault: &str,
        machine: &str,
        now: i64,
    ) -> Result<crate::VaultTakeover> {
        let mut db = self.lock()?;
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let audit = vault::takeover(&tx, vault, machine, now)?;
        tx.commit()?;
        Ok(audit)
    }

    fn rescreen_indexed(&self, policy: &asrv_index::ScreenPolicy) -> Result<crate::RescreenReport> {
        let mut db = self.lock()?;
        index_maintenance::rescreen(&mut db, policy)
    }

    fn begin_amem_reconcile(&self, machine: &str, project: &str) -> Result<i64> {
        let mut db = self.lock()?;
        index_maintenance::begin(&mut db, machine, project)
    }

    fn reconcile_amem(&self, manifest: &crate::AmemReconcile) -> Result<usize> {
        let mut db = self.lock()?;
        index_maintenance::reconcile(&mut db, manifest)
    }

    fn ingest_amem_notes(
        &self,
        items: &[IndexItem<'_>],
        notes: &[crate::AmemNote<'_>],
        now: i64,
    ) -> Result<IngestReport> {
        ingest::ingest_amem(&mut *self.lock()?, items, notes, now)
    }

    fn scan_amem_hygiene(&self, recipe: &str, after: i64, now: i64) -> Result<crate::HygieneScan> {
        hygiene::scan(&mut *self.lock()?, recipe, after, now)
    }

    fn amem_hygiene_input(&self, lease: &JobLease, now: i64) -> Result<Option<crate::HygienePair>> {
        hygiene::input(&*self.lock()?, lease, now)
    }

    fn finish_amem_hygiene(
        &self,
        lease: &JobLease,
        drafts: &[NewProposal],
        now: i64,
    ) -> Result<crate::JobFinish> {
        hygiene::finish(&mut *self.lock()?, lease, drafts, now)
    }

    fn queue_skill_candidate_job(
        &self,
        job: &crate::NewSkillCandidateJob,
        now: i64,
    ) -> Result<Option<i64>> {
        skill_candidates::queue(&mut *self.lock()?, job, now)
    }

    fn skill_candidate_job_input(
        &self,
        lease: &JobLease,
        now: i64,
    ) -> Result<Option<crate::SkillCandidateJob>> {
        skill_candidates::input(&*self.lock()?, lease, now)
    }

    fn finish_skill_candidate_job(
        &self,
        lease: &JobLease,
        candidate: Option<&crate::NewSkillCandidate>,
        now: i64,
    ) -> Result<crate::JobFinish> {
        skill_candidates::finish(&mut *self.lock()?, lease, candidate, now)
    }

    fn list_skill_candidates(&self, limit: u32) -> Result<Vec<crate::SkillCandidate>> {
        skill_candidates::list(&*self.lock()?, limit)
    }

    fn list_skill_candidates_for_group(
        &self,
        group_sha256: &str,
        after_id: Option<&str>,
    ) -> Result<Vec<crate::SkillCandidate>> {
        skill_candidates::list_for_group(&*self.lock()?, group_sha256, after_id)
    }

    fn decide_skill_candidate(
        &self,
        id: &str,
        status: crate::SkillCandidateStatus,
        now: i64,
    ) -> Result<Option<crate::SkillCandidate>> {
        skill_candidates::decide(&mut *self.lock()?, id, status, now)
    }

    fn skill_mining_inputs(
        &self,
        projects: &[String],
        namespace: &EmbeddingNamespace<'_>,
    ) -> Result<crate::SkillMiningInputs> {
        skill_mining::inputs(&*self.lock()?, projects, namespace)
    }

    fn arev_descriptor_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        descriptor_hashes: &[String],
    ) -> Result<Vec<crate::ArevDescriptorVector>> {
        skill_mining::descriptor_vectors(&*self.lock()?, namespace, descriptor_hashes)
    }

    fn put_arev_descriptor_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[crate::ArevDescriptorVector],
    ) -> Result<()> {
        skill_mining::put_descriptor_vectors(&mut *self.lock()?, namespace, vectors)
    }

    fn ingest_vmem(&self, batch: VmemIngest<'_>, now: i64) -> Result<IngestReport> {
        let mut db = self.lock()?;
        ingest::ingest(&mut db, batch, now)
    }

    fn ingest_cursors(&self, machine_id: &str) -> Result<Vec<IngestCursor>> {
        let db = self.lock()?;
        ingest::cursors(&db, machine_id)
    }

    fn vmem_hashes(&self, vault_id: &str) -> Result<Vec<(String, String)>> {
        let db = self.lock()?;
        let mut stmt = db.prepare(
            "SELECT stem,content_sha256 FROM vmem_notes WHERE vault_id=?1 ORDER BY stem",
        )?;
        Ok(stmt
            .query_map([vault_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?)
    }

    fn enrichment_delta(
        &self,
        vault: &str,
        namespace: &str,
        since: i64,
        limit: u32,
    ) -> Result<Vec<VectorDelta>> {
        let db = self.lock()?;
        ingest::delta(&db, vault, namespace, since, limit)
    }

    fn search_details(&self, key: &ItemKey, hash: &str) -> Result<Option<SearchDetails>> {
        let db = self.lock()?;
        ingest::details(&db, key, hash)
    }

    fn active_embedding_stage(&self) -> Result<Option<EmbeddingStage>> {
        let db = self.lock()?;
        let job_id: Option<i64> = db.query_row(
            "SELECT s.job_id FROM active_embedding_namespace a JOIN embedding_stages s ON s.namespace_id=a.namespace_id",
            [], |row| row.get(0),
        ).optional()?;
        match job_id {
            Some(id) => embedding::load(&db, id),
            None => Ok(None),
        }
    }

    fn upsert_items(&self, items: &[IndexItem<'_>]) -> Result<()> {
        let mut connection = self.lock()?;
        Ok(HybridIndex::new(&mut connection).upsert_items(items)?)
    }

    fn put_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[ItemVector<'_>],
    ) -> Result<PutReport> {
        let mut connection = self.lock()?;
        Ok(HybridIndex::new(&mut connection).put_vectors(namespace, vectors)?)
    }

    fn lexical_search(
        &self,
        query: &str,
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        let mut connection = self.lock()?;
        Ok(HybridIndex::new(&mut connection).search_lexical(query, filter, limit)?)
    }

    fn vector_search(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        query: &[f32],
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        let mut connection = self.lock()?;
        Ok(HybridIndex::new(&mut connection).search_vector(namespace, query, filter, limit)?)
    }

    fn stage_embedding(&self, stage: &EmbeddingStage, now: i64) -> Result<i64> {
        let mut connection = self.lock()?;
        embedding::stage(&mut connection, stage, now)
    }

    fn embedding_stage(&self, job_id: i64) -> Result<Option<EmbeddingStage>> {
        let connection = self.lock()?;
        embedding::load(&connection, job_id)
    }

    fn embedding_candidates(
        &self,
        stage: &EmbeddingStage,
        limit: u32,
    ) -> Result<Vec<EmbeddingCandidate>> {
        let connection = self.lock()?;
        embedding::candidates(&connection, stage, limit)
    }

    fn finish_embedding_batch(
        &self,
        lease: &JobLease,
        namespace: &EmbeddingNamespace<'_>,
        results: &[EmbeddingResult<'_>],
        now: i64,
    ) -> Result<crate::JobFinish> {
        let mut connection = self.lock()?;
        embedding::finish(&mut connection, lease, namespace, results, now)
    }

    fn embedding_progress(&self, namespace_id: &str) -> Result<EmbeddingProgress> {
        let connection = self.lock()?;
        embedding::progress(&connection, namespace_id)
    }

    fn switch_embedding(&self, namespace_id: &str) -> Result<EmbeddingProgress> {
        let mut connection = self.lock()?;
        embedding::switch(&mut connection, namespace_id)
    }

    fn active_embedding_namespace(&self) -> Result<Option<String>> {
        let connection = self.lock()?;
        Ok(connection
            .query_row(
                "SELECT namespace_id FROM active_embedding_namespace WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .optional()?)
    }

    fn upsert_machine(&self, meta: MachineMeta<'_>) -> Result<()> {
        self.lock()?.execute(
            "INSERT INTO machines (machine_id, last_seen_at) VALUES (?1, ?2)
             ON CONFLICT(machine_id) DO UPDATE SET last_seen_at =
                MAX(machines.last_seen_at, excluded.last_seen_at)",
            params![meta.machine_id, meta.last_seen_at],
        )?;
        Ok(())
    }

    fn get_cursor(&self, machine_id: &str, stream: &str, scope_id: &str) -> Result<Option<u64>> {
        Ok(self
            .lock()?
            .query_row(
                "SELECT position FROM cursors WHERE machine_id = ?1 AND stream = ?2 AND scope_id = ?3",
                params![machine_id, stream, scope_id],
                |row| {
                    let bytes: Vec<u8> = row.get(0)?;
                    let bytes = bytes.try_into().map_err(|_| rusqlite::Error::InvalidQuery)?;
                    Ok(u64::from_be_bytes(bytes))
                },
            )
            .optional()?)
    }

    fn advance_cursor(
        &self,
        machine_id: &str,
        stream: &str,
        scope_id: &str,
        cursor: u64,
    ) -> Result<()> {
        // SQLite compares BLOBs bytewise, making the big-endian cursor monotonic across all u64s.
        self.lock()?.execute(
            "INSERT INTO cursors (machine_id, stream, scope_id, position)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(machine_id, stream, scope_id) DO UPDATE SET position = excluded.position
             WHERE excluded.position > cursors.position",
            params![
                machine_id,
                stream,
                scope_id,
                cursor.to_be_bytes().as_slice()
            ],
        )?;
        Ok(())
    }

    fn enqueue_job(&self, job: NewJob<'_>, now: i64) -> Result<i64> {
        let mut connection = self.lock()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing = transaction
            .query_row(
                "SELECT id FROM jobs WHERE dedupe_key = ?1",
                [job.dedupe_key],
                |row| row.get(0),
            )
            .optional()?;
        let id = match existing {
            Some(id) => id,
            None => transaction.query_row(
                "INSERT INTO jobs (dedupe_key, kind, state, available_at, max_attempts)
                 VALUES (?1, ?2, 'queued', ?3, ?4) RETURNING id",
                params![job.dedupe_key, job.kind, now, job.max_attempts],
                |row| row.get(0),
            )?,
        };
        transaction.commit()?;
        Ok(id)
    }

    fn lease_enrichment_job(
        &self,
        now: i64,
        lease_for: Duration,
        allow_vmem: bool,
        allow_hygiene: bool,
        allow_distill: bool,
        allow_skill_miner: bool,
    ) -> Result<Option<JobLease>> {
        let seconds = i64::try_from(lease_for.as_secs())?;
        if seconds == 0 || lease_for.subsec_nanos() != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "job lease must be a positive number of whole seconds",
            )
            .into());
        }
        let expires = now.checked_add(seconds).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "job lease expiration overflows",
            )
        })?;

        let mut connection = self.lock()?;
        let transaction = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        transaction.execute(
            "UPDATE jobs SET state = CASE
                    WHEN attempts >= max_attempts THEN 'dead_letter' ELSE 'queued' END,
                available_at = leased_until, leased_until = NULL, error_class = 'lease_expired'
             WHERE state = 'leased' AND leased_until <= ?1",
            [now],
        )?;
        let lease = transaction
            .query_row(
                "UPDATE jobs SET state = 'leased', attempts = attempts + 1, leased_until = ?2
                 WHERE id = (
                    SELECT id FROM jobs WHERE state IN ('queued', 'failed') AND available_at <= ?1
                    AND (?3 OR kind <> ?4) AND (?6 OR kind <> ?7)
                    AND (?8 OR kind <> ?9)
                    AND (?10 OR kind <> ?11)
                    ORDER BY CASE
                        WHEN kind = ?5 THEN 0
                        WHEN kind = ?4 AND attempts > 0 THEN 2
                        ELSE 1
                    END, available_at, id LIMIT 1
                 ) RETURNING id, kind, attempts",
                params![
                    now,
                    expires,
                    allow_vmem,
                    crate::VMEM_ENRICH,
                    crate::EMBED_BATCH,
                    allow_hygiene,
                    crate::AMEM_HYGIENE,
                    allow_distill,
                    crate::DISTILL_SESSION,
                    allow_skill_miner,
                    crate::SKILL_MINER
                ],
                |row| {
                    Ok(JobLease {
                        id: row.get(0)?,
                        kind: row.get(1)?,
                        attempt: row.get(2)?,
                    })
                },
            )
            .optional()?;
        transaction.commit()?;
        Ok(lease)
    }

    fn normalize_retry_budgets(&self) -> Result<u64> {
        // Rows from older versions may exceed the enrichment ceiling or lack an error class.
        let changed = self.lock()?.execute(
            "UPDATE jobs SET max_attempts = max(attempts, min(max_attempts, ?1)),
                error_class = CASE WHEN state <> 'leased' AND error_class IS NULL
                        AND enrichment_error_class IS NULL AND (state = 'dead_letter' OR attempts >= ?1)
                    THEN 'transient' ELSE error_class END,
                state = CASE WHEN state IN ('queued', 'failed') AND attempts >= ?1
                    THEN 'dead_letter' ELSE state END
             WHERE kind IN (?2, ?3, ?4, ?5) AND ((max_attempts > ?1 AND attempts < ?1)
                OR (max_attempts > attempts AND attempts >= ?1)
                OR (state IN ('queued', 'failed') AND attempts >= ?1)
                OR (state = 'dead_letter' AND error_class IS NULL AND enrichment_error_class IS NULL))",
            params![
                crate::MAX_TOTAL_ATTEMPTS,
                crate::VMEM_ENRICH,
                crate::AMEM_HYGIENE,
                crate::DISTILL_SESSION,
                crate::SKILL_MINER,
            ],
        )?;
        Ok(changed as u64)
    }

    fn extend_job_lease(&self, lease: &JobLease, now: i64, lease_for: Duration) -> Result<bool> {
        let until = crate::lease_deadline(now, lease_for)?;
        Ok(self.lock()?.execute(
            "UPDATE jobs SET leased_until = max(leased_until, ?4)
             WHERE id = ?1 AND attempts = ?2 AND state = 'leased' AND leased_until > ?3",
            params![lease.id, lease.attempt, now, until],
        )? == 1)
    }

    fn complete_job(&self, lease: &JobLease, now: i64) -> Result<bool> {
        Ok(self.lock()?.execute(
            "UPDATE jobs SET state = 'completed', leased_until = NULL, error_class = NULL
             WHERE id = ?1 AND attempts = ?2 AND state = 'leased' AND leased_until > ?3",
            params![lease.id, lease.attempt, now],
        )? == 1)
    }

    fn fail_job(&self, lease: &JobLease, now: i64, error: JobErrorClass) -> Result<bool> {
        let retry_at = now.saturating_add(1_i64 << lease.attempt.min(8));
        let (error_class, enrichment_error_class) = error.storage_columns();
        Ok(self.lock()?.execute(
            "UPDATE jobs SET state = CASE
                    WHEN ?6 OR attempts >= max_attempts THEN 'dead_letter' ELSE 'failed' END,
                leased_until = NULL, error_class = ?4, available_at = ?5, enrichment_error_class = ?7
             WHERE id = ?1 AND attempts = ?2 AND state = 'leased' AND leased_until > ?3",
            params![
                lease.id,
                lease.attempt,
                now,
                error_class,
                retry_at,
                error.is_terminal(),
                enrichment_error_class
            ],
        )? == 1)
    }

    fn list_dead_letter_jobs(&self, limit: u32) -> Result<Vec<DeadLetter>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT id, kind, attempts, coalesce(enrichment_error_class,error_class), attempts >= max_attempts
             FROM jobs WHERE state = 'dead_letter' ORDER BY id LIMIT ?1",
        )?;
        let rows = statement.query_map([limit], |row| {
            let error: String = row.get(3)?;
            let error = JobErrorClass::from_storage(&error).ok_or(rusqlite::Error::InvalidQuery)?;
            Ok(DeadLetter {
                id: row.get(0)?,
                kind: row.get(1)?,
                attempts: row.get(2)?,
                error,
                exhausted: row.get(4)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    fn dead_letter_classes(&self) -> Result<Vec<(JobErrorClass, bool, u64)>> {
        let connection = self.lock()?;
        let mut statement = connection.prepare(
            "SELECT coalesce(enrichment_error_class,error_class), attempts >= max_attempts, COUNT(*)
             FROM jobs WHERE state = 'dead_letter' GROUP BY 1, 2 ORDER BY 1, 2",
        )?;
        let rows = statement.query_map([], |row| {
            let class: String = row.get(0)?;
            let class = JobErrorClass::from_storage(&class).ok_or(rusqlite::Error::InvalidQuery)?;
            Ok((class, row.get(1)?, row.get::<_, i64>(2)? as u64))
        })?;
        Ok(rows.collect::<rusqlite::Result<Vec<_>>>()?)
    }

    fn retry_dead_letter_job(&self, id: i64, now: i64) -> Result<crate::JobRetry> {
        let connection = self.lock()?;
        let changed = connection.execute(
            "UPDATE jobs SET state = 'queued', available_at = ?2,
                max_attempts = CASE WHEN kind IN (?4, ?5, ?7, ?8) THEN min(attempts + ?3, ?6)
                    ELSE attempts + ?3 END,
                error_class = NULL, enrichment_error_class = NULL
             WHERE id = ?1 AND state = 'dead_letter'
               AND (kind NOT IN (?4, ?5, ?7, ?8) OR attempts < ?6)",
            params![
                id,
                now,
                crate::RETRY_ATTEMPTS,
                crate::VMEM_ENRICH,
                crate::AMEM_HYGIENE,
                crate::MAX_TOTAL_ATTEMPTS,
                crate::DISTILL_SESSION,
                crate::SKILL_MINER,
            ],
        )?;
        if changed == 1 {
            return Ok(crate::JobRetry::Requeued);
        }
        let dead: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM jobs WHERE id = ?1 AND state = 'dead_letter')",
            [id],
            |row| row.get(0),
        )?;
        Ok(if dead {
            crate::JobRetry::CeilingReached
        } else {
            crate::JobRetry::NotDeadLetter
        })
    }

    fn embedding_coverage(&self) -> Result<Vec<crate::NamespaceCoverage>> {
        let connection = self.lock()?;
        embedding::coverage(&connection)
    }

    fn llm_usage_summary(&self, since: i64) -> Result<Vec<crate::UsageSummary>> {
        let connection = self.lock()?;
        llm::summary(&connection, since)
    }

    fn ingest_arev(&self, batch: &crate::ArevIngest<'_>, now: i64) -> Result<IngestReport> {
        arev::ingest(&mut *self.lock()?, batch, now)
    }

    fn arev_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>> {
        arev::cursor(&*self.lock()?, machine_id, source)
    }

    fn ingest_ahub(&self, batch: &crate::AhubIngest<'_>, now: i64) -> Result<IngestReport> {
        ahub::ingest(&mut *self.lock()?, batch, now)
    }

    fn ingest_ahub_executions(
        &self,
        batch: &crate::AhubExecutionIngest<'_>,
        now: i64,
    ) -> Result<IngestReport> {
        ahub_execution::ingest(&mut *self.lock()?, batch, now)
    }

    fn ahub_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>> {
        ahub::cursor(&*self.lock()?, machine_id, source)
    }

    fn ahub_kind_page(
        &self,
        project_id: &str,
        kinds: &[&str],
        after: Option<(&str, i64)>,
        limit: usize,
    ) -> Result<Vec<crate::AhubDigestRow>> {
        ahub::kind_page(&*self.lock()?, project_id, kinds, after, limit)
    }

    fn adec_dataset_window(&self, project: &str) -> Result<(i64, i64)> {
        Ok(self
            .lock()?
            .query_row(crate::ahub::DATASET_WINDOW, [project], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })?)
    }

    fn ahub_route_page(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        after: Option<&crate::AhubRouteKey>,
        limit: usize,
    ) -> Result<Vec<crate::AhubDigestRow>> {
        ahub::route_page(&*self.lock()?, snapshot, after, limit)
    }

    fn ahub_task_page(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        key: &crate::AhubTaskKey,
        after: i64,
        limit: usize,
    ) -> Result<Vec<crate::AhubDigestRow>> {
        ahub::task_page(&*self.lock()?, snapshot, key, after, limit)
    }

    fn ahub_loss_end(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        machine: &str,
        epoch: &str,
    ) -> Result<u64> {
        ahub::loss_end(&*self.lock()?, snapshot, machine, epoch)
    }

    fn ahub_losses(&self, project_id: &str) -> Result<Vec<(String, crate::AhubLoss)>> {
        ahub::losses(&*self.lock()?, project_id)
    }

    fn ingest_adec(&self, batch: &crate::AdecIngest<'_>, now: i64) -> Result<IngestReport> {
        adec::ingest(&mut *self.lock()?, batch, now)
    }

    fn adec_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>> {
        adec::cursor(&*self.lock()?, machine_id, source)
    }

    fn adec_shadow(&self, machine_id: &str, shadow_id: &str) -> Result<Option<crate::AdecShadow>> {
        adec::shadow(&*self.lock()?, machine_id, shadow_id, None)
    }

    /// Proposal and outcome visible in the specified project at the pinned revision.
    fn adec_shadow_at(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        machine_id: &str,
        shadow_id: &str,
    ) -> Result<Option<crate::AdecShadow>> {
        adec::shadow(&*self.lock()?, machine_id, shadow_id, Some(snapshot))
    }

    fn ingest_ares(&self, batch: &crate::AresSnapshot<'_>, now: i64) -> Result<crate::AresReport> {
        ares::ingest(&mut *self.lock()?, batch, now)
    }

    fn take_over_study(
        &self,
        study_id: &str,
        machine_id: &str,
        now: i64,
    ) -> Result<crate::StudyTakeover> {
        ares::takeover(&mut *self.lock()?, study_id, machine_id, now)
    }

    fn ares_pending_revision(&self, study_id: &str, machine_id: &str) -> Result<Option<i64>> {
        ares::pending_revision(&*self.lock()?, study_id, machine_id)
    }

    fn ares_cursor(&self, machine_id: &str, source: &str) -> Result<Option<(String, i64)>> {
        ares::cursor(&*self.lock()?, machine_id, source)
    }

    fn ares_rows(&self, study_id: &str) -> Result<Vec<crate::AresStoredRow>> {
        ares::rows(&*self.lock()?, study_id)
    }
}

impl JobErrorClass {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::EmbeddingConfig
                | Self::EmbeddingClient
                | Self::EmbeddingResponse
                | Self::ProviderModelMismatch
                | Self::EnrichmentInput
                | Self::EnrichmentConfig
                | Self::EnrichmentAuth
        )
    }

    fn storage_columns(self) -> (Option<&'static str>, Option<&'static str>) {
        let class = self.as_str();
        match self {
            Self::ProviderModelMismatch
            | Self::EnrichmentInput
            | Self::EnrichmentResponse
            | Self::EnrichmentConfig
            | Self::EnrichmentAuth => (None, Some(class)),
            _ => (Some(class), None),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnsupportedKind => "unsupported_kind",
            Self::LeaseExpired => "lease_expired",
            Self::Transient => "transient",
            Self::EmbeddingConfig => "embedding_config",
            Self::EmbeddingClient => "embedding_client",
            Self::EmbeddingResponse => "embedding_response",
            Self::EmbeddingTransient => "embedding_transient",
            Self::ProviderModelMismatch => "provider_model_mismatch",
            Self::EnrichmentInput => "enrichment_input",
            Self::EnrichmentResponse => "enrichment_response",
            Self::EnrichmentConfig => "enrichment_config",
            Self::EnrichmentAuth => "enrichment_auth",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ItemKey, ItemScope, PrivacyTier};

    #[test]
    fn version_one_database_upgrades_and_searches_through_storage_contract() {
        let data = tempfile::tempdir().unwrap();
        {
            let mut connection = asrv_index::open(&data.path().join("server.db")).unwrap();
            asrv_index::migrate(&mut connection, &MIGRATIONS[..1]).unwrap();
            connection
                .execute("INSERT INTO machines VALUES ('machine', 1)", [])
                .unwrap();
        }
        let storage = SqliteStorageBackend::open(data.path()).unwrap();
        let storage: &dyn StorageBackend = &storage;
        assert_eq!(storage.ping().unwrap(), MIGRATIONS.len() as u32);
        assert_eq!(storage.stats().unwrap().machine_count, 1);

        let key = ItemKey {
            scope: ItemScope::Amem,
            scope_id: "project".into(),
            item_id: "entry".into(),
        };
        let sha = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        storage
            .upsert_items(&[IndexItem {
                key: &key,
                machine_id: "machine",
                session_id: Some("session"),
                content_sha256: sha,
                body: "searchable text",
                privacy_tier: PrivacyTier::Private,
            }])
            .unwrap();
        let namespace = EmbeddingNamespace {
            model: "example",
            version: "1",
            dimensions: 2,
        };
        storage
            .put_vectors(
                &namespace,
                &[ItemVector {
                    key: &key,
                    expected_sha256: sha,
                    values: &[1.0, 0.0],
                }],
            )
            .unwrap();

        let filter = SearchFilter::default();
        assert_eq!(
            storage.lexical_search("searchable", filter, 1).unwrap()[0].key,
            key
        );
        assert_eq!(
            storage
                .vector_search(&namespace, &[1.0, 0.0], filter, 1)
                .unwrap()[0]
                .key,
            key
        );
    }
}

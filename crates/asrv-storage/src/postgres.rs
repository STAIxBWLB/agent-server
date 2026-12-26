//! Synchronous pooled PostgreSQL storage. Invoke this backend on blocking threads.

use std::{io, path::Path, time::Duration};

use ::postgres::{
    Client, Config, Transaction,
    config::{Host, SslMode},
};
use postgres_native_tls::MakeTlsConnector;
use r2d2::{Pool, PooledConnection};
use r2d2_postgres::PostgresConnectionManager;

use crate::*;

mod adec;
mod ahub;
mod ahub_execution;
mod ares;
mod arev;
mod capture;
mod cjk;
mod embedding;
mod enrichment;
pub(crate) mod import;
pub(crate) mod ingest;
mod jobs;
mod lineage;
mod maintenance;
mod proposals;
mod search;
mod skill_candidates;
mod skill_mining;
mod usage;
mod vault;

pub(crate) const MIGRATIONS: &[&str] = &[
    include_str!("postgres/schema.sql"),
    include_str!("postgres/advanced.sql"),
    include_str!("postgres/vault.sql"),
    include_str!("postgres/nullable_deltas.sql"),
    include_str!("postgres/cjk.sql"),
    include_str!("postgres/llm_attempt_times.sql"),
    include_str!("postgres/proposal_lifecycle.sql"),
    include_str!("postgres/arev.sql"),
    "ALTER TABLE proposals DROP CONSTRAINT IF EXISTS proposals_privacy_tier;
     ALTER TABLE proposals ADD CONSTRAINT proposals_privacy_tier CHECK
        (draft::jsonb->>'privacyTier' IS NULL OR
            (target = 'amem' AND draft::jsonb->>'privacyTier' IN ('public', 'private', 'pii')));",
    include_str!("postgres/adec.sql"),
    include_str!("postgres/capture_proposals.sql"),
    include_str!("postgres/ares.sql"),
    include_str!("postgres/ares_takeover.sql"),
    "CREATE TABLE IF NOT EXISTS room_store_marker (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        created_at BIGINT NOT NULL
    );",
    include_str!("postgres/ahub.sql"),
    include_str!("postgres/amem_kind_task.sql"),
    include_str!("postgres/arev_descriptor_vectors.sql"),
    include_str!("postgres/llm_skill_miner.sql"),
    include_str!("postgres/skill_candidates.sql"),
    include_str!("postgres/ahub_losses.sql"),
    include_str!("postgres/adec_paging.sql"),
    include_str!("postgres/adec_snapshot.sql"),
    include_str!("postgres/ahub_executions.sql"),
];
type Manager = PostgresConnectionManager<MakeTlsConnector>;

#[derive(Debug)]
pub enum StorageError {
    PostgresUseConnect,
    PostgresUsePgDump,
    PostgresTlsRequired,
    PostgresTlsSetup,
    PostgresUrlInvalid,
    PostgresDimensions,
    PostgresSchemaMissing,
    PostgresSchemaNeedsMigration { found: i32, supported: i32 },
    PostgresSchemaTooNew { found: i32, supported: i32 },
}

impl std::fmt::Display for StorageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PostgresUseConnect => f.write_str("A local data directory cannot open PostgreSQL. Set storage.url and use PostgresStorageBackend::connect."),
            Self::PostgresUsePgDump => f.write_str("A PostgreSQL database cannot be backed up as a SQLite file. Use pg_dump."),
            Self::PostgresTlsRequired => f.write_str("A remote PostgreSQL connection cannot disable TLS. Configure server TLS and set sslmode=require in storage.url."),
            Self::PostgresTlsSetup => f.write_str("Cannot initialize PostgreSQL TLS. Check the system certificate store."),
            Self::PostgresUrlInvalid => f.write_str("Invalid PostgreSQL connection settings. Check storage.url or ASRV_STORAGE_URL."),
            Self::PostgresDimensions => f.write_str("PostgreSQL supports at most 16000 embedding dimensions. Choose a smaller embedding model or use the sqlite driver."),
            Self::PostgresSchemaMissing => f.write_str(
                "The PostgreSQL target has no recorded asrv migrations. Start asrv serve once or check the storage URL.",
            ),
            Self::PostgresSchemaNeedsMigration { found, supported } => write!(f,
                "PostgreSQL schema {found} requires migration to schema {supported}. Start asrv serve with the current binary to migrate it.",
            ),
            Self::PostgresSchemaTooNew { found, supported } => write!(f,
                "PostgreSQL schema {found} is newer than supported schema {supported}. Upgrade asrv before opening this schema."),
        }
    }
}
impl Error for StorageError {}

pub struct PostgresStorageBackend {
    pool: Pool<Manager>,
    schema: String,
}

impl PostgresStorageBackend {
    pub fn connect(url: &str, schema: &str) -> Result<Self> {
        Self::connect_with_password(url, schema, None)
    }

    pub fn connect_with_password(url: &str, schema: &str, password: Option<&str>) -> Result<Self> {
        Self::connect_impl(url, schema, password, true)
    }

    /// Open a current asrv schema without creating it or running migrations.
    pub fn connect_existing(url: &str, schema: &str, password: Option<&str>) -> Result<Self> {
        Self::connect_impl(url, schema, password, false)
    }

    fn connect_impl(
        url: &str,
        schema: &str,
        password: Option<&str>,
        initialize: bool,
    ) -> Result<Self> {
        if schema.is_empty()
            || schema.len() > 63
            || !schema.as_bytes()[0].is_ascii_lowercase()
            || !schema
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
            || matches!(schema, "public" | "information_schema")
            || schema.starts_with("pg_")
        {
            return Err(io::Error::other(
                "Invalid PostgreSQL schema name. Choose a dedicated lowercase storage schema.",
            )
            .into());
        }
        let config = connection_config(url, schema, password)?;
        let tls = MakeTlsConnector::new(
            native_tls::TlsConnector::new().map_err(|_| StorageError::PostgresTlsSetup)?,
        );
        let mut client = config.connect(tls.clone())?;
        if initialize {
            initialize_schema(&mut client, schema)?;
        } else {
            inspect_existing_schema(&mut client, schema)?;
        }
        drop(client);
        let pool = Pool::builder()
            .max_size(8)
            .min_idle(Some(0))
            .connection_timeout(Duration::from_secs(5))
            .build(PostgresConnectionManager::new(config, tls))?;
        Ok(Self {
            pool,
            schema: schema.into(),
        })
    }

    fn client(&self) -> Result<PooledConnection<Manager>> {
        Ok(self.pool.get()?)
    }

    pub(crate) fn write<T>(
        &self,
        operation: impl FnOnce(&mut Transaction<'_>) -> Result<T>,
    ) -> Result<T> {
        let mut client = self.client()?;
        let mut tx = client.transaction()?;
        tx.query_one("SELECT singleton FROM index_writer FOR UPDATE", &[])?;
        let value = operation(&mut tx)?;
        tx.commit()?;
        Ok(value)
    }
}

fn initialize_schema(client: &mut Client, schema: &str) -> Result<()> {
    let mut tx = client.transaction()?;
    // Extension installation and version inspection must be serialized across initializers.
    tx.query_one("SELECT pg_advisory_xact_lock(137817231)", &[])?;
    tx.batch_execute(&format!("CREATE SCHEMA IF NOT EXISTS \"{schema}\""))?;
    tx.batch_execute(&format!(
        "CREATE TABLE IF NOT EXISTS \"{schema}\".schema_version (version integer NOT NULL)"
    ))?;
    let version_sql = format!("SELECT version FROM \"{schema}\".schema_version");
    let version: i32 = tx.query_opt(&version_sql, &[])?.map_or(0, |row| row.get(0));
    validate_schema_version(version)?;
    tx.batch_execute("CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public")?;
    for (index, migration) in MIGRATIONS.iter().enumerate().skip(version as usize) {
        tx.batch_execute(migration)?;
        if index == 4 {
            cjk::backfill(&mut tx)?;
        }
        tx.execute(&format!("DELETE FROM \"{schema}\".schema_version"), &[])?;
        tx.execute(
            &format!("INSERT INTO \"{schema}\".schema_version VALUES ($1)"),
            &[&((index + 1) as i32)],
        )?;
    }
    tx.commit()?;
    Ok(())
}

fn inspect_existing_schema(client: &mut Client, schema: &str) -> Result<()> {
    let mut tx = client.build_transaction().read_only(true).start()?;
    let version_table = format!("\"{schema}\".schema_version");
    let exists: bool = tx
        .query_one("SELECT to_regclass($1) IS NOT NULL", &[&version_table])?
        .get(0);
    if !exists {
        return Err(StorageError::PostgresSchemaMissing.into());
    }
    let version: i32 = tx
        .query_opt(&format!("SELECT version FROM {version_table}"), &[])?
        .map_or(0, |row| row.get(0));
    if version == 0 {
        return Err(StorageError::PostgresSchemaMissing.into());
    }
    validate_schema_version(version)?;
    let supported = MIGRATIONS.len() as i32;
    if version < supported {
        return Err(StorageError::PostgresSchemaNeedsMigration {
            found: version,
            supported,
        }
        .into());
    }
    tx.commit()?;
    Ok(())
}

fn validate_schema_version(version: i32) -> Result<()> {
    let supported = MIGRATIONS.len() as i32;
    if version > supported {
        return Err(StorageError::PostgresSchemaTooNew {
            found: version,
            supported,
        }
        .into());
    }
    if version < 0 {
        return Err(io::Error::other(
            "Invalid PostgreSQL schema version. Restore a verified database backup.",
        )
        .into());
    }
    Ok(())
}

pub(crate) fn inspect_target(url: &str, schema: &str, password: Option<&str>) -> Result<Client> {
    let config = connection_config(url, schema, password)?;
    let tls = MakeTlsConnector::new(
        native_tls::TlsConnector::new().map_err(|_| StorageError::PostgresTlsSetup)?,
    );
    Ok(config.connect(tls)?)
}

fn connection_config(url: &str, schema: &str, password: Option<&str>) -> Result<Config> {
    let mut config: Config = url.parse().map_err(|_| StorageError::PostgresUrlInvalid)?;
    let loopback = config.get_hosts().iter().all(|host| match host {
        Host::Tcp(name) => {
            name.eq_ignore_ascii_case("localhost")
                || name
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
        }
        Host::Unix(_) => true,
    }) && config
        .get_hostaddrs()
        .iter()
        .all(|address| address.is_loopback());
    // The secret-file override and exact internal service alias identify the Compose path.
    let compose_internal = password.is_some()
        && config.get_hosts() == [Host::Tcp("asrv-postgres".into())]
        && config.get_hostaddrs().is_empty();
    if loopback || compose_internal {
        // Match the previous local NoTls default. Require remains an explicit
        // request for certificate- and hostname-verified TLS.
        if config.get_ssl_mode() == SslMode::Prefer {
            config.ssl_mode(SslMode::Disable);
        }
    } else {
        if config.get_ssl_mode() == SslMode::Disable {
            return Err(StorageError::PostgresTlsRequired.into());
        }
        config.ssl_mode(SslMode::Require);
    }
    if let Some(password) = password {
        config.password(password);
    }
    let existing = config.get_options().unwrap_or("");
    config.options(&format!("{existing} -c search_path=\"{schema}\",public"));
    config.connect_timeout(Duration::from_secs(5));
    Ok(config)
}

fn kind(scope: ItemScope) -> &'static str {
    match scope {
        ItemScope::Amem => "amem",
        ItemScope::Vmem => "vmem",
    }
}
fn scope(value: &str) -> Result<ItemScope> {
    match value {
        "amem" => Ok(ItemScope::Amem),
        "vmem" => Ok(ItemScope::Vmem),
        _ => Err(IndexError::Corrupt("unknown item scope").into()),
    }
}
fn tier(value: PrivacyTier) -> &'static str {
    match value {
        PrivacyTier::Standard => "standard",
        PrivacyTier::Private => "private",
        PrivacyTier::Pii => "pii",
    }
}
fn privacy(value: &str) -> Result<PrivacyTier> {
    match value {
        "standard" => Ok(PrivacyTier::Standard),
        "private" => Ok(PrivacyTier::Private),
        "pii" => Ok(PrivacyTier::Pii),
        _ => Err(IndexError::Corrupt("unknown item privacy").into()),
    }
}

fn invalid(message: &'static str) -> Box<dyn Error + Send + Sync> {
    IndexError::Invalid(message).into()
}

impl StorageBackend for PostgresStorageBackend {
    fn open(_data_dir: &Path) -> Result<Self>
    where
        Self: Sized,
    {
        Err(StorageError::PostgresUseConnect.into())
    }

    fn close(self) -> Result<()>
    where
        Self: Sized,
    {
        drop(self);
        Ok(())
    }

    fn ping(&self) -> Result<u32> {
        Ok(u32::try_from(
            self.client()?
                .query_one("SELECT version FROM schema_version", &[])?
                .get::<_, i32>(0),
        )?)
    }

    fn room_store_marked(&self) -> Result<bool> {
        Ok(self
            .client()?
            .query_one("SELECT EXISTS(SELECT 1 FROM room_store_marker)", &[])?
            .get(0))
    }

    fn mark_room_store(&self, now: i64) -> Result<()> {
        self.client()?.execute(
            "INSERT INTO room_store_marker (id, created_at) VALUES (1, $1) ON CONFLICT (id) DO NOTHING",
            &[&now],
        )?;
        Ok(())
    }

    fn stats(&self) -> Result<Stats> {
        let mut db = self.client()?;
        let r=db.query_one(
            "SELECT (SELECT version FROM schema_version),(SELECT count(*) FROM machines),
             coalesce((SELECT sum(pg_total_relation_size(c.oid))::bigint FROM pg_class c
               JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1 AND c.relkind='r'),0),
             count(*) FILTER(WHERE state='queued'),count(*) FILTER(WHERE state='leased'),
             count(*) FILTER(WHERE state='failed'),count(*) FILTER(WHERE state='dead_letter'),
             count(*) FILTER(WHERE state='dead_letter' AND kind IN ('vmem_enrich','amem_hygiene','distill_session','skill_miner') AND attempts>=$2) FROM jobs",
             &[&self.schema, &i64::from(crate::MAX_TOTAL_ATTEMPTS)],
        )?;
        Ok(Stats {
            schema_version: u32::try_from(r.get::<_, i32>(0))?,
            machine_count: u64::try_from(r.get::<_, i64>(1))?,
            storage_size_bytes: u64::try_from(r.get::<_, i64>(2))?,
            jobs: JobCounts {
                queued: u64::try_from(r.get::<_, i64>(3))?,
                leased: u64::try_from(r.get::<_, i64>(4))?,
                failed: u64::try_from(r.get::<_, i64>(5))?,
                dead_letter: u64::try_from(r.get::<_, i64>(6))?,
                retry_exhausted: u64::try_from(r.get::<_, i64>(7))?,
            },
        })
    }

    fn backup(&self, _destination: &Path) -> Result<()> {
        Err(StorageError::PostgresUsePgDump.into())
    }

    fn upsert_lineage_edge(&self, edge: &LineageEdge) -> Result<()> {
        self.write(|tx| lineage::upsert(tx, edge))
    }

    fn delete_lineage_edge(&self, edge: &LineageEdge) -> Result<()> {
        lineage::delete(&mut *self.client()?, edge)
    }

    fn lineage(
        &self,
        reference: &str,
        groups: &[std::collections::BTreeSet<LineageScope>],
        extra: &[LineageScope],
    ) -> Result<LineageLookup> {
        lineage::lookup(&mut *self.client()?, reference, groups, extra)
    }

    fn record_llm_usage(&self, entry: &LlmUsage) -> Result<()> {
        usage::record(&mut *self.client()?, entry)
    }

    fn llm_usage_for_job(&self, job_id: i64) -> Result<Vec<LlmUsage>> {
        usage::list(&mut *self.client()?, job_id)
    }
    fn llm_tokens_for_month(&self, provider: &str, now: i64) -> Result<u64> {
        usage::tokens_for_month(&mut *self.client()?, provider, now)
    }

    fn ingest_capture(&self, session: &crate::CaptureSession, now: i64) -> Result<bool> {
        capture::ingest(&mut *self.client()?, session, now)
    }

    fn distill_input(&self, lease: &JobLease, now: i64) -> Result<Option<crate::CaptureSession>> {
        capture::input(&mut *self.client()?, lease, now)
    }

    fn finish_distill(
        &self,
        lease: &JobLease,
        proposals: &[NewProposal],
        now: i64,
    ) -> Result<crate::JobFinish> {
        capture::finish(&mut *self.client()?, lease, proposals, now)
    }

    fn insert_proposal(&self, proposal: &NewProposal) -> Result<i64> {
        self.write(|tx| proposals::insert(tx, proposal))
    }

    fn list_proposals(&self, query: &ProposalQuery) -> Result<ProposalPage> {
        proposals::list(&mut *self.client()?, query)
    }

    fn ack_stale_proposals(&self, target: ProposalTarget, scope: &str) -> Result<u64> {
        if !target.valid_scope(scope) {
            return Err(ProposalError::Invalid.into());
        }
        self.write(|tx| proposals::ack_stale(tx, target, scope))
    }

    fn ack_proposal(&self, id: i64, ack: &ProposalAck) -> Result<Proposal> {
        self.write(|tx| proposals::ack(tx, id, ack))
    }

    fn queue_vmem_enrichment(&self, recipe: &VmemEnrichmentRecipe<'_>, now: i64) -> Result<()> {
        self.write(|tx| enrichment::queue_vmem(tx, recipe, now))
    }

    fn vmem_enrichment_input(
        &self,
        lease: &JobLease,
        now: i64,
    ) -> Result<Option<VmemEnrichmentInput>> {
        enrichment::vmem_input(&mut *self.client()?, lease, now)
    }

    fn vmem_current_hash(&self, vault: &str, stem: &str) -> Result<Option<String>> {
        Ok(self
            .client()?
            .query_opt(
                "SELECT content_sha256 FROM items WHERE kind='vmem' AND scope_id=$1 AND item_id=$2",
                &[&vault, &stem],
            )?
            .map(|r| r.get(0)))
    }

    fn finish_vmem_enrichment(
        &self,
        lease: &JobLease,
        drafts: &[NewProposal],
        now: i64,
    ) -> Result<crate::JobFinish> {
        self.write(|tx| enrichment::finish_vmem(tx, lease, drafts, now))
    }

    fn delete_indexed(&self, request: &IndexDelete) -> Result<usize> {
        self.write(|tx| maintenance::delete(tx, request))
    }

    fn delete_vault_as_machine(&self, request: &IndexDelete, machine: &str) -> Result<usize> {
        if request.target != ProposalTarget::Vmem {
            return Err(VaultOwnershipError::WrongMachine.into());
        }
        self.write(|tx| {
            vault::authorize(tx, &request.scope, machine)?;
            maintenance::delete(tx, request)
        })
    }

    fn take_over_vault(&self, vault: &str, machine: &str, now: i64) -> Result<VaultTakeover> {
        self.write(|tx| vault::takeover(tx, vault, machine, now))
    }

    fn rescreen_indexed(&self, policy: &asrv_index::ScreenPolicy) -> Result<RescreenReport> {
        self.write(|tx| maintenance::rescreen(tx, policy))
    }

    fn begin_amem_reconcile(&self, machine: &str, project: &str) -> Result<i64> {
        self.write(|tx| maintenance::begin(tx, machine, project))
    }

    fn reconcile_amem(&self, manifest: &AmemReconcile) -> Result<usize> {
        self.write(|tx| maintenance::reconcile(tx, manifest))
    }

    fn ingest_amem_notes(
        &self,
        items: &[IndexItem<'_>],
        notes: &[crate::AmemNote<'_>],
        now: i64,
    ) -> Result<IngestReport> {
        self.write(|tx| ingest::amem(tx, items, notes, now))
    }

    fn scan_amem_hygiene(&self, recipe: &str, after: i64, now: i64) -> Result<HygieneScan> {
        self.write(|tx| enrichment::scan(tx, recipe, after, now))
    }

    fn amem_hygiene_input(&self, lease: &JobLease, now: i64) -> Result<Option<HygienePair>> {
        enrichment::hygiene_input(&mut *self.client()?, lease, now)
    }

    fn finish_amem_hygiene(
        &self,
        lease: &JobLease,
        drafts: &[NewProposal],
        now: i64,
    ) -> Result<crate::JobFinish> {
        self.write(|tx| enrichment::finish_hygiene(tx, lease, drafts, now))
    }

    fn queue_skill_candidate_job(
        &self,
        job: &NewSkillCandidateJob,
        now: i64,
    ) -> Result<Option<i64>> {
        self.write(|tx| skill_candidates::queue(tx, job, now))
    }

    fn skill_candidate_job_input(
        &self,
        lease: &JobLease,
        now: i64,
    ) -> Result<Option<SkillCandidateJob>> {
        skill_candidates::input(&mut *self.client()?, lease, now)
    }

    fn finish_skill_candidate_job(
        &self,
        lease: &JobLease,
        candidate: Option<&NewSkillCandidate>,
        now: i64,
    ) -> Result<JobFinish> {
        self.write(|tx| skill_candidates::finish(tx, lease, candidate, now))
    }

    fn list_skill_candidates(&self, limit: u32) -> Result<Vec<SkillCandidate>> {
        skill_candidates::list(&mut *self.client()?, limit)
    }

    fn list_skill_candidates_for_group(
        &self,
        group_sha256: &str,
        after_id: Option<&str>,
    ) -> Result<Vec<SkillCandidate>> {
        skill_candidates::list_for_group(&mut *self.client()?, group_sha256, after_id)
    }

    fn decide_skill_candidate(
        &self,
        id: &str,
        status: SkillCandidateStatus,
        now: i64,
    ) -> Result<Option<SkillCandidate>> {
        self.write(|tx| skill_candidates::decide(tx, id, status, now))
    }

    fn skill_mining_inputs(
        &self,
        projects: &[String],
        namespace: &EmbeddingNamespace<'_>,
    ) -> Result<crate::SkillMiningInputs> {
        let mut client = self.client()?;
        skill_mining::inputs(&mut *client, projects, namespace)
    }

    fn arev_descriptor_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        descriptor_hashes: &[String],
    ) -> Result<Vec<crate::ArevDescriptorVector>> {
        let mut client = self.client()?;
        skill_mining::descriptor_vectors(&mut *client, namespace, descriptor_hashes)
    }

    fn put_arev_descriptor_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[crate::ArevDescriptorVector],
    ) -> Result<()> {
        self.write(|tx| skill_mining::put_descriptor_vectors(tx, namespace, vectors))
    }

    fn ingest_vmem(&self, batch: VmemIngest<'_>, now: i64) -> Result<IngestReport> {
        self.write(|tx| ingest::vmem(tx, batch, now))
    }

    fn ingest_cursors(&self, machine_id: &str) -> Result<Vec<IngestCursor>> {
        ingest::cursors(&mut *self.client()?, machine_id)
    }

    fn vmem_hashes(&self, vault_id: &str) -> Result<Vec<(String, String)>> {
        Ok(self.client()?.query("SELECT item_id,content_sha256 FROM items WHERE kind='vmem' AND scope_id=$1 ORDER BY item_id COLLATE \"C\"",&[&vault_id])?
            .into_iter().map(|r| (r.get(0),r.get(1))).collect())
    }

    fn enrichment_delta(
        &self,
        vault: &str,
        namespace: &str,
        since: i64,
        limit: u32,
    ) -> Result<Vec<VectorDelta>> {
        search::delta(&mut *self.client()?, vault, namespace, since, limit)
    }

    fn search_details(&self, key: &ItemKey, hash: &str) -> Result<Option<SearchDetails>> {
        search::details(&mut *self.client()?, key, hash)
    }

    fn active_embedding_stage(&self) -> Result<Option<EmbeddingStage>> {
        embedding::active_stage(&mut *self.client()?)
    }

    fn upsert_items(&self, items: &[IndexItem<'_>]) -> Result<()> {
        self.write(|tx| ingest::upsert(tx, items))
    }

    fn put_vectors(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        vectors: &[ItemVector<'_>],
    ) -> Result<PutReport> {
        self.write(|tx| search::put(tx, namespace, vectors))
    }

    fn lexical_search(
        &self,
        query: &str,
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        search::lexical(&mut *self.client()?, query, filter, limit)
    }

    fn vector_search(
        &self,
        namespace: &EmbeddingNamespace<'_>,
        query: &[f32],
        filter: SearchFilter<'_>,
        limit: usize,
    ) -> Result<Vec<SearchHit>> {
        search::vector(&mut *self.client()?, namespace, query, filter, limit)
    }

    fn stage_embedding(&self, stage: &EmbeddingStage, now: i64) -> Result<i64> {
        self.write(|tx| embedding::stage(tx, stage, now))
    }

    fn embedding_stage(&self, job_id: i64) -> Result<Option<EmbeddingStage>> {
        embedding::load(&mut *self.client()?, job_id)
    }

    fn embedding_candidates(
        &self,
        stage: &EmbeddingStage,
        limit: u32,
    ) -> Result<Vec<EmbeddingCandidate>> {
        embedding::candidates(&mut *self.client()?, stage, limit)
    }

    fn finish_embedding_batch(
        &self,
        lease: &JobLease,
        namespace: &EmbeddingNamespace<'_>,
        results: &[EmbeddingResult<'_>],
        now: i64,
    ) -> Result<crate::JobFinish> {
        self.write(|tx| embedding::finish(tx, lease, namespace, results, now))
    }

    fn embedding_progress(&self, namespace_id: &str) -> Result<EmbeddingProgress> {
        embedding::progress(&mut *self.client()?, namespace_id)
    }

    fn switch_embedding(&self, namespace_id: &str) -> Result<EmbeddingProgress> {
        self.write(|tx| embedding::switch(tx, namespace_id))
    }

    fn active_embedding_namespace(&self) -> Result<Option<String>> {
        Ok(self
            .active_embedding_stage()?
            .map(|stage| stage.namespace_id))
    }

    fn upsert_machine(&self, meta: MachineMeta<'_>) -> Result<()> {
        ingest::machine(&mut *self.client()?, meta.machine_id, meta.last_seen_at)
    }

    fn get_cursor(&self, machine_id: &str, stream: &str, scope_id: &str) -> Result<Option<u64>> {
        ingest::cursor(&mut *self.client()?, machine_id, stream, scope_id)
    }

    fn advance_cursor(
        &self,
        machine_id: &str,
        stream: &str,
        scope_id: &str,
        cursor: u64,
    ) -> Result<()> {
        ingest::advance(
            &mut *self.client()?,
            machine_id,
            stream,
            scope_id,
            &cursor.to_be_bytes(),
        )
    }

    fn enqueue_job(&self, job: NewJob<'_>, now: i64) -> Result<i64> {
        jobs::enqueue(&mut *self.client()?, job, now)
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
        jobs::lease(
            &mut *self.client()?,
            now,
            lease_for,
            allow_vmem,
            allow_hygiene,
            allow_distill,
            allow_skill_miner,
        )
    }

    fn normalize_retry_budgets(&self) -> Result<u64> {
        jobs::normalize(&mut *self.client()?)
    }

    fn extend_job_lease(&self, lease: &JobLease, now: i64, lease_for: Duration) -> Result<bool> {
        jobs::extend(&mut *self.client()?, lease, now, lease_for)
    }

    fn complete_job(&self, lease: &JobLease, now: i64) -> Result<bool> {
        jobs::complete(&mut *self.client()?, lease, now)
    }

    fn fail_job(&self, lease: &JobLease, now: i64, error: JobErrorClass) -> Result<bool> {
        jobs::fail(&mut *self.client()?, lease, now, error)
    }

    fn list_dead_letter_jobs(&self, limit: u32) -> Result<Vec<DeadLetter>> {
        jobs::dead(&mut *self.client()?, limit)
    }

    fn dead_letter_classes(&self) -> Result<Vec<(JobErrorClass, bool, u64)>> {
        jobs::dead_classes(&mut *self.client()?)
    }

    fn retry_dead_letter_job(&self, id: i64, now: i64) -> Result<crate::JobRetry> {
        jobs::retry(&mut *self.client()?, id, now)
    }

    fn embedding_coverage(&self) -> Result<Vec<crate::NamespaceCoverage>> {
        embedding::coverage(&mut *self.client()?)
    }

    fn llm_usage_summary(&self, since: i64) -> Result<Vec<crate::UsageSummary>> {
        usage::summary(&mut *self.client()?, since)
    }

    fn ingest_arev(&self, batch: &ArevIngest<'_>, now: i64) -> Result<IngestReport> {
        self.write(|tx| arev::ingest(tx, batch, now))
    }

    fn arev_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>> {
        arev::cursor(&mut *self.client()?, machine_id, source)
    }

    fn ingest_ahub(&self, batch: &AhubIngest<'_>, now: i64) -> Result<IngestReport> {
        self.write(|tx| ahub::ingest(tx, batch, now))
    }

    fn ingest_ahub_executions(
        &self,
        batch: &crate::AhubExecutionIngest<'_>,
        now: i64,
    ) -> Result<IngestReport> {
        self.write(|tx| ahub_execution::ingest(tx, batch, now))
    }

    fn ahub_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>> {
        ahub::cursor(&mut *self.client()?, machine_id, source)
    }

    fn ahub_kind_page(
        &self,
        project_id: &str,
        kinds: &[&str],
        after: Option<(&str, i64)>,
        limit: usize,
    ) -> Result<Vec<AhubDigestRow>> {
        ahub::kind_page(&mut *self.client()?, project_id, kinds, after, limit)
    }

    fn adec_dataset_window(&self, project: &str) -> Result<(i64, i64)> {
        let row = self
            .client()?
            .query_one(crate::ahub::DATASET_WINDOW, &[&project])?;
        Ok((row.get(0), row.get(1)))
    }

    fn ahub_route_page(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        after: Option<&AhubRouteKey>,
        limit: usize,
    ) -> Result<Vec<AhubDigestRow>> {
        ahub::route_page(&mut *self.client()?, snapshot, after, limit)
    }

    fn ahub_task_page(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        key: &AhubTaskKey,
        after: i64,
        limit: usize,
    ) -> Result<Vec<AhubDigestRow>> {
        ahub::task_page(&mut *self.client()?, snapshot, key, after, limit)
    }

    fn ahub_loss_end(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        machine: &str,
        epoch: &str,
    ) -> Result<u64> {
        ahub::loss_end(&mut *self.client()?, snapshot, machine, epoch)
    }

    fn ahub_losses(&self, project_id: &str) -> Result<Vec<(String, crate::AhubLoss)>> {
        ahub::losses(&mut *self.client()?, project_id)
    }

    fn ingest_adec(&self, batch: &AdecIngest<'_>, now: i64) -> Result<IngestReport> {
        self.write(|tx| adec::ingest(tx, batch, now))
    }

    fn adec_cursor(&self, machine_id: &str, source: &str) -> Result<Option<String>> {
        adec::cursor(&mut *self.client()?, machine_id, source)
    }

    fn adec_shadow(&self, machine_id: &str, shadow_id: &str) -> Result<Option<AdecShadow>> {
        adec::shadow(&mut *self.client()?, machine_id, shadow_id, None)
    }

    /// Proposal and outcome visible in the specified project at the pinned revision.
    fn adec_shadow_at(
        &self,
        snapshot: crate::DatasetSnapshot<'_>,
        machine_id: &str,
        shadow_id: &str,
    ) -> Result<Option<crate::AdecShadow>> {
        adec::shadow(&mut *self.client()?, machine_id, shadow_id, Some(snapshot))
    }

    fn ingest_ares(&self, batch: &crate::AresSnapshot<'_>, now: i64) -> Result<crate::AresReport> {
        self.write(|tx| ares::ingest(tx, batch, now))
    }

    fn take_over_study(&self, study_id: &str, machine_id: &str, now: i64) -> Result<StudyTakeover> {
        self.write(|tx| ares::takeover(tx, study_id, machine_id, now))
    }

    fn ares_pending_revision(&self, study_id: &str, machine_id: &str) -> Result<Option<i64>> {
        ares::pending_revision(&mut *self.client()?, study_id, machine_id)
    }

    fn ares_cursor(&self, machine_id: &str, source: &str) -> Result<Option<(String, i64)>> {
        ares::cursor(&mut *self.client()?, machine_id, source)
    }

    fn ares_rows(&self, study_id: &str) -> Result<Vec<crate::AresStoredRow>> {
        ares::rows(&mut *self.client()?, study_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn remote_requires_tls_and_options_are_preserved() {
        let remote = connection_config(
            "postgres://fixture@database.example.test/fixture?options=-c%20statement_timeout%3D2000",
            "asrv", None,
        ).unwrap();
        assert_eq!(remote.get_ssl_mode(), SslMode::Require);
        assert_eq!(
            remote.get_options(),
            Some("-c statement_timeout=2000 -c search_path=\"asrv\",public")
        );
        let refusal = connection_config(
            "postgres://fixture@database.example.test/fixture?sslmode=disable",
            "asrv",
            None,
        )
        .unwrap_err();
        assert!(matches!(
            refusal.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresTlsRequired)
        ));
        let local = connection_config(
            "postgres://fixture@127.0.0.1/fixture?sslmode=disable",
            "asrv",
            None,
        )
        .unwrap();
        assert_eq!(local.get_ssl_mode(), SslMode::Disable);
        let loopback_prefer =
            connection_config("postgres://fixture@localhost/fixture", "asrv", None).unwrap();
        assert_eq!(loopback_prefer.get_ssl_mode(), SslMode::Disable);
        let loopback_require = connection_config(
            "postgres://fixture@localhost/fixture?sslmode=require",
            "asrv",
            None,
        )
        .unwrap();
        assert_eq!(loopback_require.get_ssl_mode(), SslMode::Require);
        let compose = connection_config(
            "postgres://fixture@asrv-postgres/fixture",
            "asrv",
            Some("fixture"),
        )
        .unwrap();
        assert_eq!(compose.get_ssl_mode(), SslMode::Disable);
    }

    #[test]
    fn refuses_a_newer_postgres_schema() {
        let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let hash = format!(
            "{:x}",
            Sha256::digest(dir.path().as_os_str().as_encoded_bytes())
        );
        let schema = format!("asrv_test_{}", &hash[..24]);
        let missing = PostgresStorageBackend::connect_existing(&url, &schema, None)
            .err()
            .expect("missing schema");
        assert!(matches!(
            missing.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresSchemaMissing)
        ));
        let exists: bool = inspect_target(&url, &schema, None)
            .unwrap()
            .query_one("SELECT to_regnamespace($1) IS NOT NULL", &[&schema])
            .unwrap()
            .get(0);
        assert!(!exists);
        let db = PostgresStorageBackend::connect(&url, &schema).unwrap();
        db.client()
            .unwrap()
            .execute("UPDATE schema_version SET version=999", &[])
            .unwrap();
        let err = PostgresStorageBackend::connect(&url, &schema)
            .err()
            .expect("newer schema");
        assert!(matches!(
            err.downcast_ref::<StorageError>(),
            Some(StorageError::PostgresSchemaTooNew { found: 999, .. })
        ));
        assert!(err.to_string().contains("Upgrade asrv"));
        assert_eq!(db.ping().unwrap(), 999);
    }
    #[test]
    fn cjk_migration_backfills_existing_rows_from_the_lexical_prefix() {
        let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
            return;
        };
        let dir = tempfile::tempdir().unwrap();
        let hash = format!(
            "{:x}",
            Sha256::digest(dir.path().as_os_str().as_encoded_bytes())
        );
        let schema = format!("asrv_test_{}", &hash[..24]);
        let storage = PostgresStorageBackend::connect(&url, &schema).unwrap();
        let key = ItemKey {
            scope: ItemScope::Vmem,
            scope_id: "vault".into(),
            item_id: "prior".into(),
        };
        storage
            .upsert_items(&[IndexItem {
                key: &key,
                machine_id: "fixture",
                session_id: None,
                content_sha256: &"a".repeat(64),
                body: &format!("사업단은 {} 가가나", "x".repeat(64 * 1024)),
                privacy_tier: PrivacyTier::Standard,
            }])
            .unwrap();
        let mut client = storage.client().unwrap();
        client
            .batch_execute(include_str!("postgres/proposal_lifecycle.sql"))
            .unwrap();
        client.batch_execute(
            "DROP TABLE skill_candidates, skill_candidate_jobs, capture_sources, distill_jobs;
             ALTER TABLE items DROP COLUMN cjk_document, DROP COLUMN cjk_text, DROP COLUMN cjk_exact;
             ALTER TABLE llm_usage DROP COLUMN recorded_at;
             UPDATE schema_version SET version=4",
        ).unwrap();
        drop(client);
        drop(storage);
        let migrated = PostgresStorageBackend::connect(&url, &schema).unwrap();
        let hits = migrated
            .lexical_search("사업단", SearchFilter::default(), 10)
            .unwrap();
        assert_eq!(
            hits.into_iter().map(|hit| hit.key).collect::<Vec<_>>(),
            [key]
        );
        assert!(
            migrated
                .lexical_search("가가나", SearchFilter::default(), 10)
                .unwrap()
                .is_empty()
        );
    }
}

mod access_jwt;
pub mod adec_dataset;
mod auth;
pub mod broker;
pub mod digest;
mod embed_worker;
mod enrichment;
mod http;
mod index_maintenance;
pub mod ingest;
mod jobs_routes;
mod lineage;
mod log;
pub mod mcp;
mod proposals_routes;
mod routing_insights;
mod search;
mod skill_candidate_routes;
mod spec_insights;
mod storage_config;
mod vault;

use std::{
    net::SocketAddr,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

pub use auth::{CreatedToken, create_token, read_token, revoke_token, rotate_token};
pub use embed_worker::{embedding_coverage, stage_embedding, switch_embedding};
pub use http::{Running, serve, start, worker};
pub use ingest::StudyTakeoverRequest;
pub use search::{DeltaResponse, SearchMode, SearchRequest, SearchScope};
pub use storage_config::require_sqlite_storage;
pub use vault::VaultTakeoverRequest;

#[derive(Debug)]
pub struct ServerConfig {
    pub address: SocketAddr,
    pub data_dir: PathBuf,
    pub token_file: Option<PathBuf>,
    pub no_worker: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum ServerError {
    #[error(
        "Non-loopback serving requires authentication. Run `asrv token create` first or configure ASRV_ACCESS_TEAM and ASRV_ACCESS_AUD."
    )]
    AuthenticationRequired,
    #[error(
        "Cannot load the bearer principal. Check the permissions and contents of auth/principal.json in the data directory."
    )]
    PrincipalInvalid,
    #[error(
        "The data directory has no bearer principal. Run `asrv token create --data-dir DIR --out FILE` before serving."
    )]
    PrincipalMissing,
    #[error(
        "A bearer principal already exists in this data directory. Use asrv token rotate to create a successor key."
    )]
    PrincipalExists,
    #[error(
        "Invalid key ID, label or machine ID. Use a 32-digit hex key ID, a nonempty label and a valid machine ID."
    )]
    PrincipalKeyInvalid,
    #[error(
        "The key ID is not registered. Check the ID returned when creating or rotating the key."
    )]
    PrincipalKeyMissing,
    #[error(
        "The bearer registry reached its key or byte limit. Revoke retired keys before rotating again."
    )]
    PrincipalKeyLimit,
    #[error("Cannot create the bearer principal. Check that the data directory is writable.")]
    PrincipalWrite,
    #[error(
        "Cannot read the bearer token file. Supply a readable file containing the token from `asrv token create`."
    )]
    TokenFileInvalid,
    #[error(
        "The token file does not match the bearer principal. Supply the token created for this data directory."
    )]
    TokenMismatch,
    #[error("Cannot write the bearer token file. Choose an unused path in a writable directory.")]
    TokenWrite,
    #[error("Cannot generate a bearer token. Check the operating system random source.")]
    RandomUnavailable,
    #[error(
        "Cloudflare Access configuration is invalid. Set ASRV_ACCESS_TEAM to the team name and ASRV_ACCESS_AUD to the application audience."
    )]
    AccessConfiguration,
    #[error(
        "Cannot load a usable Cloudflare Access JWKS. Check the team name, Internet connectivity, and TLS trust."
    )]
    AccessKeys,
    #[error("Cannot open or query storage. Check the data directory and available disk space.")]
    Storage,
    #[error("Invalid storage configuration. Check storage.driver and storage.url in config.json.")]
    StorageConfig,
    #[error(
        "Invalid ASRV_STORAGE_DRIVER. Set it to sqlite or postgres, or unset it to use storage.driver in config.json."
    )]
    StorageDriverOverride,
    #[error("PostgreSQL has no configured URL. Set storage.url or ASRV_STORAGE_URL.")]
    StorageUrlMissing,
    #[error(
        "Cannot read a PostgreSQL password from ASRV_STORAGE_PASSWORD_FILE. Supply a readable nonempty secret file."
    )]
    StoragePassword,
    #[error(
        "This build has no PostgreSQL backend. Use the postgres-enabled server image or set storage.driver to sqlite."
    )]
    PostgresFeatureRequired,
    #[error(
        "Cannot open PostgreSQL storage. Check storage.url, credentials, server TLS and schema permissions."
    )]
    PostgresConnection,
    #[cfg(feature = "postgres")]
    #[error(transparent)]
    PostgresStorage(#[from] asrv_storage::StorageError),
    #[error(
        "This command operates on a SQLite file, but storage.driver is postgres. Use pg_dump for PostgreSQL backups and manage the database with PostgreSQL tools."
    )]
    SqliteFileRequired,
    #[error(transparent)]
    StorageSchema(#[from] asrv_storage::SchemaTooNew),
    #[error(
        "The data directory has no server database. Check --data-dir or start asrv serve first."
    )]
    StorageMissing,
    #[error("Cannot bind or run the HTTP server. Check the requested address and port.")]
    Listen,
    #[error("Invalid rooms configuration: {0}. Check rooms in config.json.")]
    Rooms(#[from] crate::broker::blind_room::RoomsConfigError),
    #[error(
        "Cannot open rooms.db in the data directory. Check that no other asrv process holds it and that the file is not empty, corrupt or from an unsupported version."
    )]
    RoomsStore,
    #[error(
        "rooms.db is missing, but server storage records that this deployment created it. Restore rooms.db from the same backup, or set rooms.initialize to true for one start to create an empty room store."
    )]
    RoomsStateMissing,
    #[error("Cannot load screening policy: {0}. Check denyPaths and piiPatterns in config.json.")]
    ScreenPolicy(&'static str),
    #[error("Cannot read the current time. Check the system clock.")]
    Clock,
    #[error(transparent)]
    EmbeddingProvider(#[from] asrv_providers::ProviderError),
    #[error(
        "Embedding rebuild cannot proceed. Check the queued namespace and provider response, then rebuild."
    )]
    EmbeddingStage,
    #[error(transparent)]
    EmbeddingStageCause(#[from] asrv_storage::EmbeddingStageError),
    #[error(transparent)]
    EmbeddingSwitchCause(#[from] asrv_storage::EmbeddingSwitchError),
    #[error(
        "Embedding provider configuration changed after the rebuild was queued. Restore it or choose a new namespace and rebuild."
    )]
    EmbeddingStageConfigMismatch,
}

impl ServerError {
    fn storage_open(error: Box<dyn std::error::Error + Send + Sync>) -> Self {
        match error.downcast::<asrv_storage::SchemaTooNew>() {
            Ok(error) => Self::StorageSchema(*error),
            Err(_) => Self::Storage,
        }
    }

    pub fn schema_upgrade_hint(&self) -> Option<&'static str> {
        matches!(self, Self::StorageSchema(_)).then_some(asrv_storage::SchemaTooNew::NEXT)
    }
}

fn unix_seconds() -> Result<i64, ServerError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_secs()).ok())
        .ok_or(ServerError::Clock)
}

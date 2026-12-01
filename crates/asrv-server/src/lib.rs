mod access_jwt;
mod auth;
mod embed_worker;
mod http;

use std::{
    net::SocketAddr,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

pub use auth::{CreatedToken, create_token, read_token};
pub use embed_worker::stage_embedding;
pub use http::serve;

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
        "A bearer principal already exists in this data directory. Choose a fresh data directory to create a new principal."
    )]
    PrincipalExists,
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
    #[error("Cannot bind or run the HTTP server. Check the requested address and port.")]
    Listen,
    #[error("Cannot read the current time. Check the system clock.")]
    Clock,
    #[error(transparent)]
    EmbeddingProvider(#[from] asrv_providers::ProviderError),
    #[error(
        "Embedding rebuild cannot proceed. Check provider configuration and namespace coverage."
    )]
    EmbeddingStage,
    #[error(transparent)]
    EmbeddingStageCause(#[from] asrv_storage::EmbeddingStageError),
    #[error("Embedding provider configuration changed after the rebuild was queued")]
    EmbeddingStageConfigMismatch,
}

fn unix_seconds() -> Result<i64, ServerError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_secs()).ok())
        .ok_or(ServerError::Clock)
}

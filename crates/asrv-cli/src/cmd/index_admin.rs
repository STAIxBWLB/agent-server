use std::path::Path;

use asrv_server::{ServerError, embedding_coverage, stage_embedding, switch_embedding};
use asrv_storage::EmbeddingProgress;
use clap::Subcommand;
use serde_json::json;

use crate::{Failure, cli::Cli, output};

#[derive(Subcommand)]
pub enum IndexCommand {
    /// Queue a background rebuild for a configured embedding provider.
    Rebuild {
        #[arg(long)]
        provider: String,
    },
    /// Show embedding coverage for every staged namespace.
    Status,
    /// Make a fully processed namespace with usable vectors active.
    Switch {
        #[arg(long)]
        namespace: String,
        #[arg(long, required = true)]
        confirm: bool,
    },
}

pub async fn run(cli: &Cli, command: &IndexCommand, data_dir: &Path) -> Result<(), Failure> {
    let data_dir = data_dir.to_path_buf();
    match command {
        IndexCommand::Rebuild { provider } => {
            let provider = provider.clone();
            let (namespace, job_id, progress) =
                storage_operation(move || stage_embedding(&data_dir, &provider))
                    .await
                    .map_err(|error| {
                        Failure::new(
                            "could not queue the embedding rebuild",
                            error.to_string(),
                            next_step(&error),
                        )
                    })?;
            report_progress(
                cli,
                "Embedding rebuild queued",
                &namespace,
                Some(job_id),
                &progress,
            )
        }
        IndexCommand::Status => {
            let namespaces = storage_operation(move || embedding_coverage(&data_dir))
                .await
                .map_err(|error| {
                    Failure::new(
                        "could not read embedding coverage",
                        error.to_string(),
                        next_step(&error),
                    )
                })?;
            report_coverage(cli, &namespaces)
        }
        IndexCommand::Switch { namespace, .. } => {
            let namespace_id = namespace.clone();
            let progress = storage_operation(move || switch_embedding(&data_dir, &namespace_id))
                .await
                .map_err(|error| {
                    Failure::new(
                        "could not switch the embedding namespace",
                        error.to_string(),
                        next_step(&error),
                    )
                })?;
            report_progress(
                cli,
                "Embedding namespace active",
                namespace,
                None,
                &progress,
            )
        }
    }
}

fn next_step(error: &ServerError) -> &'static str {
    match error {
        ServerError::EmbeddingSwitchCause(refusal) => refusal.next,
        ServerError::StorageMissing => "Start asrv serve once or check the data directory.",
        ServerError::PostgresFeatureRequired => {
            "Use the PostgreSQL-enabled image or rebuild asrv with --features postgres."
        }
        #[cfg(feature = "postgres")]
        ServerError::PostgresStorage(asrv_storage::StorageError::PostgresDimensions) => {
            "Choose a smaller embedding model or use the sqlite driver."
        }
        #[cfg(feature = "postgres")]
        ServerError::PostgresStorage(asrv_storage::StorageError::PostgresSchemaMissing) => {
            "Start asrv serve once or check the storage URL."
        }
        #[cfg(feature = "postgres")]
        ServerError::PostgresStorage(
            asrv_storage::StorageError::PostgresSchemaNeedsMigration { .. },
        ) => "Start asrv serve with the current binary to migrate the schema.",
        #[cfg(feature = "postgres")]
        ServerError::PostgresStorage(asrv_storage::StorageError::PostgresSchemaTooNew {
            ..
        }) => "Upgrade asrv before opening this schema.",
        _ => error
            .schema_upgrade_hint()
            .unwrap_or("Check the data directory and the selected storage configuration."),
    }
}

async fn storage_operation<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, ServerError> + Send + 'static,
) -> Result<T, ServerError> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(|_| ServerError::Storage)?
}

fn report_progress(
    cli: &Cli,
    title: &str,
    namespace: &str,
    job_id: Option<i64>,
    progress: &EmbeddingProgress,
) -> Result<(), Failure> {
    let mut payload = json!({
        "namespaceId": namespace,
        "written": progress.written,
        "failed": progress.failed,
        "skipped": progress.skipped,
        "upstreamModel": progress.upstream_model,
    });
    let mut fields = vec![
        ("Namespace", namespace.to_owned()),
        ("Written", progress.written.to_string()),
        ("Failed", progress.failed.to_string()),
        ("Skipped", progress.skipped.to_string()),
        (
            "Upstream model",
            progress
                .upstream_model
                .as_deref()
                .unwrap_or("unavailable")
                .to_owned(),
        ),
    ];
    if let Some(job_id) = job_id {
        payload["jobId"] = json!(job_id);
        fields.insert(1, ("Job ID", job_id.to_string()));
    }
    output(cli, title, &payload, &fields)
}

fn report_coverage(
    cli: &Cli,
    namespaces: &[asrv_storage::NamespaceCoverage],
) -> Result<(), Failure> {
    let payload = json!({
        "namespaces": namespaces.iter().map(|namespace| json!({
            "namespaceId": namespace.namespace_id,
            "provider": namespace.provider,
            "onPrem": namespace.on_prem,
            "active": namespace.active,
            "jobState": namespace.job_state,
            "written": namespace.progress.written,
            "failed": namespace.progress.failed,
            "skipped": namespace.progress.skipped,
            "remaining": namespace.remaining,
            "upstreamModel": namespace.progress.upstream_model,
        })).collect::<Vec<_>>(),
    });
    let mut fields = vec![("Namespaces", namespaces.len().to_string())];
    for namespace in namespaces {
        fields.push((
            "Namespace",
            format!(
                "{}{}  {} ({})  {}  written {}, failed {}, skipped {}, remaining {}",
                namespace.namespace_id,
                if namespace.active { " (active)" } else { "" },
                namespace.provider,
                if namespace.on_prem {
                    "on-prem"
                } else {
                    "off-prem"
                },
                namespace.job_state,
                namespace.progress.written,
                namespace.progress.failed,
                namespace.progress.skipped,
                namespace.remaining,
            ),
        ));
    }
    if namespaces.is_empty() {
        fields.push(("Next", "Run asrv index rebuild --provider NAME.".to_owned()));
    }
    output(cli, "Embedding coverage", &payload, &fields)
}

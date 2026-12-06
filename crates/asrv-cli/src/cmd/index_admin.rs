use std::path::Path;

use asrv_server::{ServerError, stage_embedding, switch_embedding};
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
                            error
                                .schema_upgrade_hint()
                                .unwrap_or("Check config.json and the data directory."),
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
        IndexCommand::Switch { namespace, .. } => {
            let namespace_id = namespace.clone();
            let progress = storage_operation(move || switch_embedding(&data_dir, &namespace_id))
                .await
                .map_err(|error| {
                    let next = match &error {
                        ServerError::EmbeddingSwitchCause(refusal) => refusal.next,
                        _ => error.schema_upgrade_hint().unwrap_or(
                            "Check the data directory and the selected storage configuration.",
                        ),
                    };
                    Failure::new(
                        "could not switch the embedding namespace",
                        error.to_string(),
                        next,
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

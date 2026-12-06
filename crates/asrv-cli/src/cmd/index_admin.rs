use std::path::Path;

use asrv_server::stage_embedding;
use asrv_storage::{EmbeddingProgress, EmbeddingSwitchError, SqliteStorageBackend, StorageBackend};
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

pub fn run(cli: &Cli, command: &IndexCommand, data_dir: &Path) -> Result<(), Failure> {
    asrv_server::require_sqlite_storage(data_dir).map_err(|error| {
        Failure::new(
            "could not administer the SQLite index",
            error.to_string(),
            if matches!(error, asrv_server::ServerError::SqliteFileRequired) {
                "Choose a SQLite data directory for this command."
            } else {
                "Check the data directory and its storage configuration."
            },
        )
    })?;
    match command {
        IndexCommand::Rebuild { provider } => {
            let (namespace, job_id, progress) =
                stage_embedding(data_dir, provider).map_err(|error| {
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
            if !data_dir.join("server.db").is_file() {
                return Err(Failure::new(
                    "could not switch the embedding namespace",
                    "the data directory has no server database",
                    "Check --data-dir or start asrv serve first.",
                ));
            }
            let progress = SqliteStorageBackend::open(data_dir)
                .and_then(|storage| storage.switch_embedding(namespace))
                .map_err(|error| {
                    Failure::new(
                        "could not switch the embedding namespace",
                        error.to_string(),
                        error
                            .downcast_ref::<asrv_storage::SchemaTooNew>()
                            .map(|_| asrv_storage::SchemaTooNew::NEXT)
                            .or_else(|| {
                                error
                                    .downcast_ref::<EmbeddingSwitchError>()
                                    .map(|refusal| refusal.next)
                            })
                            .unwrap_or("Check the data directory and storage permissions."),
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

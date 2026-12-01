use std::path::Path;

use asrv_server::stage_embedding;
use asrv_storage::{SqliteStorageBackend, StorageBackend};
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
    /// Make a fully built embedding namespace active.
    Switch {
        #[arg(long)]
        namespace: String,
        #[arg(long, required = true)]
        confirm: bool,
    },
}

pub fn run(cli: &Cli, command: &IndexCommand, data_dir: &Path) -> Result<(), Failure> {
    match command {
        IndexCommand::Rebuild { provider } => {
            let (namespace_id, job_id) = stage_embedding(data_dir, provider).map_err(|error| {
                Failure::new(
                    "could not queue the embedding rebuild",
                    error.to_string(),
                    "Check config.json and the data directory.",
                )
            })?;
            output(
                cli,
                "Embedding rebuild queued",
                &json!({ "namespaceId": namespace_id, "jobId": job_id }),
                &[("Namespace", namespace_id), ("Job ID", job_id.to_string())],
            )
        }
        IndexCommand::Switch { namespace, confirm } => {
            if !confirm {
                return Err(Failure::new(
                    "could not switch the embedding namespace",
                    "explicit confirmation is required",
                    "Pass --confirm to switch namespaces.",
                ));
            }
            SqliteStorageBackend::open(data_dir)
                .and_then(|storage| storage.switch_embedding(namespace))
                .map_err(|error| {
                    Failure::new(
                        "could not switch the embedding namespace",
                        error.to_string(),
                        "Check that the rebuild has completed with full coverage.",
                    )
                })?;
            output(
                cli,
                "Embedding namespace active",
                &json!({ "namespaceId": namespace }),
                &[("Namespace", namespace.clone())],
            )
        }
    }
}

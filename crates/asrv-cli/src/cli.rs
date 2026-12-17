use std::{net::IpAddr, path::PathBuf};

use clap::{Parser, Subcommand, ValueEnum};

#[derive(Parser)]
#[command(name = "asrv", version, about = "Agent server")]
pub struct Cli {
    #[arg(long, global = true)]
    pub json: bool,
    #[arg(long, global = true, value_enum, default_value = "auto")]
    pub color: Color,
    #[arg(long, global = true)]
    pub ascii: bool,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
pub enum Color {
    Auto,
    Always,
    Never,
}

impl Color {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Always => "always",
            Self::Never => "never",
        }
    }
}

#[derive(Subcommand)]
pub enum Command {
    /// Serve MCP over newline-delimited stdio.
    Mcp(crate::mcp::McpCommand),
    /// Print the tool manifest as JSON.
    Manifest,
    /// Print MCP setup instructions.
    Setup,
    /// Start the HTTP server.
    Serve {
        #[arg(long, default_value = "127.0.0.1")]
        host: IpAddr,
        #[arg(long, default_value_t = 8796)]
        port: u16,
        #[arg(long, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
        #[arg(long, env = "ASRV_TOKEN_FILE")]
        token_file: Option<PathBuf>,
        #[arg(long, env = "ASRV_NO_WORKER")]
        no_worker: bool,
    },
    /// Process background jobs without starting an HTTP server.
    Worker {
        #[arg(long, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
    },
    /// Manage bearer credentials.
    Token {
        #[command(subcommand)]
        command: TokenCommand,
    },
    /// Migrate the local SQLite archive to PostgreSQL.
    #[cfg(feature = "postgres")]
    Storage {
        #[command(subcommand)]
        command: crate::storage_migrate::StorageCommand,
    },
    /// Create an online SQLite snapshot.
    Backup {
        #[arg(long)]
        out: PathBuf,
        #[arg(long, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
    },
    /// Probe the public health endpoint.
    Health {
        #[arg(long, env = "ASRV_ENDPOINT", default_value = "http://127.0.0.1:8796")]
        endpoint: String,
        #[command(flatten)]
        access: crate::api_client::AccessArgs,
    },
    /// Probe the authenticated status endpoint.
    Status {
        #[arg(long, env = "ASRV_ENDPOINT", default_value = "http://127.0.0.1:8796")]
        endpoint: String,
        #[arg(long, env = "ASRV_TOKEN_FILE")]
        token_file: Option<PathBuf>,
        #[command(flatten)]
        access: crate::api_client::AccessArgs,
    },
    /// Manage embedding namespaces.
    Index {
        #[arg(long, global = true, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
        #[command(subcommand)]
        command: crate::index_admin::IndexCommand,
    },
    /// Push screened amem entries and vmem snapshots.
    Push(crate::push::PushCommand),
    /// Administer ares study ownership.
    Study {
        #[command(subcommand)]
        command: crate::study::StudyCommand,
    },
    /// Administer vmem vault ownership.
    Vault {
        #[command(subcommand)]
        command: crate::vault::VaultCommand,
    },
    /// Re-screen stored entries with the current server policy.
    Rescreen(crate::api_client::ConnectionArgs),
    /// Trace attested relationships between indexed references.
    Lineage(crate::lineage::LineageCommand),
    /// Summarize activity across configured insight groups.
    Digest(crate::digest::DigestCommand),
    /// Export screened evaluation data from stored events.
    Export {
        #[command(subcommand)]
        command: crate::export::ExportCommand,
    },
    /// Search indexed content.
    Search(crate::search::SearchCommand),
    /// Read model-derived proposals.
    Proposals {
        #[command(subcommand)]
        command: crate::proposals::ProposalsCommand,
    },
    /// Inspect and retry dead-lettered background jobs.
    Jobs {
        #[command(subcommand)]
        command: crate::jobs::JobsCommand,
    },
    /// Export a page of vmem enrichment vectors as JSON.
    VmemSync(crate::vmem_sync::VmemSyncCommand),
    /// Print the binary version.
    Version,
}

#[derive(Subcommand)]
pub enum TokenCommand {
    /// Generate a bearer credential.
    Create {
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
    },
    /// Create a successor key while existing keys remain valid.
    Rotate {
        #[arg(long)]
        label: String,
        /// Bind the credential to a machine for reconciliation.
        #[arg(long)]
        machine_id: Option<String>,
        #[arg(long)]
        out: Option<PathBuf>,
        #[arg(long, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
    },
    /// Revoke a key by its ID without changing other credentials.
    Revoke {
        #[arg(long)]
        key_id: String,
        #[arg(long, env = "ASRV_HOME", default_value = "./data")]
        data_dir: PathBuf,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    fn command_paths(command: &clap::Command, prefix: &str, paths: &mut Vec<String>) {
        for child in command.get_subcommands() {
            let path = format!("{prefix} {}", child.get_name());
            // Clap automatically adds a help subcommand at every branch node.
            if child.get_name() == "help" && prefix != "asrv" {
                continue;
            }
            if child.get_subcommands().next().is_none() || child.get_name() == "help" {
                paths.push(path);
            } else {
                command_paths(child, &path, paths);
            }
        }
    }

    #[test]
    fn readme_cli_reference_matches_clap() {
        let mut command = Cli::command();
        command.build();
        let mut actual = Vec::new();
        command_paths(&command, "asrv", &mut actual);
        actual.sort_unstable();

        let readme = include_str!("../../../README.md");
        let (_, reference) = readme
            .split_once("## CLI reference\n")
            .expect("README needs a CLI reference section");
        let mut documented: Vec<_> = reference
            .lines()
            .take_while(|line| !line.starts_with("## "))
            .filter_map(|line| line.strip_prefix("- `"))
            .filter_map(|line| line.split_once('`'))
            .map(|(command, _)| command)
            .filter(|command| cfg!(feature = "postgres") || *command != "asrv storage migrate")
            .collect();
        documented.sort_unstable();

        assert_eq!(actual, documented);
    }
}

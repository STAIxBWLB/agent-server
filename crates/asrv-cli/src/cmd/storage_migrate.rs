use std::path::{Path, PathBuf};

use asrv_storage::migrate::{MigrationMode, migrate_storage, read_password_file};
use clap::Subcommand;

use crate::{Failure, cli::Cli, output};

#[derive(Subcommand)]
pub enum StorageCommand {
    /// Verify or copy SQLite storage into an empty PostgreSQL target.
    Migrate {
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: String,
        #[arg(long, conflicts_with = "confirm")]
        dry_run: bool,
        #[arg(long)]
        confirm: bool,
    },
}

pub async fn run(cli: &Cli, command: &StorageCommand) -> Result<(), Failure> {
    let StorageCommand::Migrate {
        from,
        to,
        dry_run,
        confirm,
    } = command;
    if !dry_run && !confirm {
        return Err(Failure::new(
            "storage migration refused",
            "a write requires explicit confirmation",
            "Preview with --dry-run, then rerun with --confirm for the verified empty target.",
        ));
    }
    let source = from
        .strip_prefix("sqlite://")
        .map(Path::new)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| {
            Failure::new(
                "storage migration refused",
                "the SQLite source URL is invalid",
                "Supply --from sqlite:/// followed by the absolute database path.",
            )
        })?;
    if !to.starts_with("postgres://") && !to.starts_with("postgresql://") {
        return Err(Failure::new(
            "storage migration refused",
            "the PostgreSQL target URL is invalid",
            "Supply a postgres:// or postgresql:// connection URL for the target.",
        ));
    }
    let password = std::env::var_os("ASRV_STORAGE_PASSWORD_FILE")
        .map(PathBuf::from)
        .map(|path| read_password_file(&path))
        .transpose()
        .map_err(|_| {
            Failure::new(
                "storage migration refused",
                "the target password file is unreadable or invalid",
                "Check ASRV_STORAGE_PASSWORD_FILE and its permissions.",
            )
        })?;
    let mode = if *dry_run {
        MigrationMode::DryRun
    } else {
        MigrationMode::Confirm
    };
    let source = source.to_path_buf();
    let to = to.clone();
    let result = tokio::task::spawn_blocking(move || {
        migrate_storage(&source, &to, password.as_deref(), mode)
    })
    .await
    .map_err(|_| {
        Failure::new(
            "storage migration failed",
            "the blocking migration task did not complete",
            "Keep the SQLite source and check the target before retrying.",
        )
    })?;
    let report = result.map_err(|error| {
        Failure::new(
            "storage migration failed",
            error.to_string(),
            "Keep the SQLite source until a verified cutover succeeds.",
        )
    })?;
    let mut fields = report
        .tables
        .iter()
        .map(|table| {
            (
                "Table",
                format!(
                    "{}: {} rows, SHA-256 {}",
                    table.table, table.rows, table.sha256
                ),
            )
        })
        .collect::<Vec<_>>();
    fields.push(("Cutover ready", report.cutover_ready.to_string()));
    fields.push((
        "Skipped shadow rows",
        report.skipped_shadow_rows.to_string(),
    ));
    if report.skipped_stages.count > 0 {
        fields.push((
            "Skipped stages",
            report.skipped_stages.namespace_ids.join(", "),
        ));
        fields.push(("Next step", report.skipped_stages.next_step.into()));
    }
    output(
        cli,
        if *dry_run {
            "Storage migration preview"
        } else {
            "Storage migration verified"
        },
        &report,
        &fields,
    )
}

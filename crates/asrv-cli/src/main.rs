#[path = "cmd/client.rs"]
mod api_client;
mod cli;
#[path = "cmd/digest.rs"]
mod digest;
#[path = "cmd/export.rs"]
mod export;
#[path = "cmd/index_admin.rs"]
mod index_admin;
#[path = "cmd/jobs.rs"]
mod jobs;
#[path = "cmd/lineage.rs"]
mod lineage;
#[path = "cmd/manifest.rs"]
mod manifest;
#[path = "cmd/mcp.rs"]
mod mcp;
mod probe;
#[path = "cmd/proposals.rs"]
mod proposals;
#[path = "cmd/push.rs"]
mod push;
#[path = "cmd/search.rs"]
mod search;
#[path = "cmd/setup.rs"]
mod setup;
#[cfg(feature = "postgres")]
#[path = "cmd/storage_migrate.rs"]
mod storage_migrate;
#[path = "cmd/study.rs"]
mod study;
#[path = "cmd/vault.rs"]
mod vault;
#[path = "cmd/vmem_sync.rs"]
mod vmem_sync;

use std::{
    io::{self, IsTerminal, Write},
    net::SocketAddr,
    process::ExitCode,
};

use asrv_server::{ServerConfig, create_token, read_token, serve};
use asrv_storage::SqliteStorageBackend;
use clap::{CommandFactory, FromArgMatches};
use cli::{Cli, Command, TokenCommand};
use serde::Serialize;
use serde_json::json;
use staix_cli_output::{
    EXIT, ErrorOptions, KvOptions, Report, ReportOptions, Styles, ascii_markers, error_spans,
    paint, resolve_color, stream_env, stream_width,
};

const VERSION: &str = env!("CARGO_PKG_VERSION");

struct Failure {
    what: &'static str,
    why: String,
    next: &'static str,
}

impl Failure {
    fn new(what: &'static str, why: impl Into<String>, next: &'static str) -> Self {
        Self {
            what,
            why: why.into(),
            next,
        }
    }

    fn io(error: io::Error) -> Self {
        Self::new(
            "could not write output",
            error.to_string(),
            "Check the output stream.",
        )
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = match Cli::command()
        .try_get_matches()
        .and_then(|matches| Cli::from_arg_matches(&matches))
    {
        Ok(cli) => cli,
        Err(error) => {
            let code = if error.use_stderr() {
                EXIT.usage
            } else {
                EXIT.ok
            };
            let _ = error.print();
            return ExitCode::from(code as u8);
        }
    };

    match run(&cli).await {
        Ok(()) => ExitCode::from(EXIT.ok as u8),
        Err(error) => {
            report_error(&cli, &error);
            ExitCode::from(EXIT.fail as u8)
        }
    }
}

async fn run(cli: &Cli) -> Result<(), Failure> {
    match &cli.command {
        Command::Proposals { command } => proposals::run(cli, command).await,
        Command::Jobs { command } => jobs::run(cli, command).await,
        Command::Push(command) => push::run(cli, command).await,
        Command::Rescreen(connection) => {
            let client = api_client::ApiClient::new(connection)?;
            let url = client.url("/v1/index/rescreen")?;
            let report: serde_json::Value = client
                .post(url, b"{}".to_vec())
                .await
                .map_err(|error| error.failure())?;
            output(
                cli,
                "Index re-screened",
                &report,
                &[
                    ("Removed", report["removed"].to_string()),
                    ("Dropped secrets", report["droppedSecret"].to_string()),
                    ("Dropped paths", report["droppedDenyPath"].to_string()),
                    ("Dropped PII", report["droppedPii"].to_string()),
                ],
            )
        }
        Command::Mcp(command) => mcp::run(command).await,
        Command::Manifest => manifest::run(),
        Command::Setup => setup::run(cli),
        Command::Lineage(command) => lineage::run(cli, command).await,
        Command::Digest(command) => digest::run(cli, command).await,
        Command::Export { command } => export::run(command).await,
        Command::Search(command) => search::run(cli, command).await,
        #[cfg(feature = "postgres")]
        Command::Storage { command } => storage_migrate::run(cli, command).await,
        Command::Study { command } => study::run(cli, command).await,
        Command::Vault { command } => vault::run(cli, command).await,
        Command::VmemSync(command) => vmem_sync::run(command).await,
        Command::Index { command, data_dir } => index_admin::run(cli, command, data_dir).await,
        Command::Serve {
            host,
            port,
            data_dir,
            token_file,
            no_worker,
        } => serve(ServerConfig {
            address: SocketAddr::new(*host, *port),
            data_dir: data_dir.clone(),
            token_file: token_file.clone(),
            no_worker: *no_worker,
        })
        .await
        .map_err(|error| {
            Failure::new(
                "could not start or run the server",
                error.to_string(),
                error
                    .schema_upgrade_hint()
                    .unwrap_or("Check `asrv serve --help` for configuration."),
            )
        }),
        Command::Worker { data_dir } => {
            asrv_server::worker(data_dir.clone())
                .await
                .map_err(|error| {
                    Failure::new(
                        "could not start or run the worker",
                        error.to_string(),
                        error
                            .schema_upgrade_hint()
                            .unwrap_or("Check the data directory and `asrv worker --help`."),
                    )
                })
        }
        Command::Token { command } => match command {
            TokenCommand::Create { out, data_dir } => {
                token_destination(out.as_deref())?;
                let created = create_token(data_dir, out.as_deref()).map_err(token_failure)?;
                output_token(cli, "Token created", created)
            }
            TokenCommand::Rotate {
                label,
                machine_id,
                out,
                data_dir,
            } => {
                token_destination(out.as_deref())?;
                let created = asrv_server::rotate_token(
                    data_dir,
                    label,
                    machine_id.as_deref(),
                    out.as_deref(),
                )
                .map_err(token_failure)?;
                output_token(cli, "Successor token created", created)
            }
            TokenCommand::Revoke { key_id, data_dir } => {
                asrv_server::revoke_token(data_dir, key_id).map_err(token_failure)?;
                output(
                    cli,
                    "Token revoked",
                    &json!({"keyId":key_id}),
                    &[("Key ID", key_id.clone())],
                )
            }
        },
        Command::Backup { out, data_dir } => {
            asrv_server::require_sqlite_storage(data_dir).map_err(|error| {
                Failure::new(
                    "could not create the SQLite backup",
                    error.to_string(),
                    "Use pg_dump for PostgreSQL, or check the SQLite storage configuration.",
                )
            })?;
            if !data_dir.join("server.db").is_file() {
                return Err(Failure::new(
                    "could not create the SQLite backup",
                    "the source database does not exist",
                    "Check --data-dir or start `asrv serve` to initialize storage.",
                ));
            }
            SqliteStorageBackend::backup_read_only(data_dir, out).map_err(|error| {
                if let Some(schema) = error.downcast_ref::<asrv_storage::SchemaTooNew>() {
                    Failure::new(
                        "could not create the SQLite backup",
                        schema.to_string(),
                        asrv_storage::SchemaTooNew::NEXT,
                    )
                } else {
                    Failure::new(
                        "could not create the SQLite backup",
                        "the source database or destination is unavailable",
                        "Check --data-dir and choose a new writable --out file.",
                    )
                }
            })?;
            output(
                cli,
                "Backup saved",
                &json!({ "out": out }),
                &[("File", out.display().to_string())],
            )
        }
        Command::Health { endpoint, access } => {
            let health: probe::Health = probe::get(endpoint, "/v1/health", None, access).await?;
            if !health.ok || !matches!(health.storage.as_str(), "sqlite" | "postgres") {
                return Err(Failure::new(
                    "health probe failed",
                    "the endpoint did not report healthy SQLite or PostgreSQL storage",
                    "Check the server and --endpoint.",
                ));
            }
            output(
                cli,
                "Healthy",
                &health,
                &[
                    ("Version", health.version.clone()),
                    ("Storage", health.storage.clone()),
                    ("Schema version", health.schema_version.to_string()),
                ],
            )
        }
        Command::Status {
            endpoint,
            token_file,
            access,
        } => {
            let token = token_file
                .as_deref()
                .map(read_token)
                .transpose()
                .map_err(|error| {
                    Failure::new(
                        "could not read the bearer credential",
                        error.to_string(),
                        "Check --token-file and its permissions.",
                    )
                })?;
            let status: probe::Status =
                probe::get(endpoint, "/v1/status", token.as_deref(), access).await?;
            let mut fields = vec![
                ("Uptime (seconds)", status.uptime_seconds.to_string()),
                ("Schema version", status.schema_version.to_string()),
                ("Machines", status.machine_count.to_string()),
                ("Storage (bytes)", status.storage_size_bytes.to_string()),
                ("Queued", status.jobs.queued.to_string()),
                ("Leased", status.jobs.leased.to_string()),
                ("Failed", status.jobs.failed.to_string()),
                ("Dead letter", status.jobs.dead_letter.to_string()),
            ];
            if let Some(enrichment) = &status.vmem_enrichment {
                fields.push(("Vmem enrichment", enrichment.state.clone()));
                if let Some(cause) = &enrichment.cause {
                    fields.push(("Enrichment cause", cause.clone()));
                }
                if let Some(next) = &enrichment.next {
                    fields.push(("Enrichment next step", next.clone()));
                }
            }
            output(cli, "Status", &status, &fields)
        }
        Command::Version => output(
            cli,
            "Version",
            &json!({ "version": VERSION }),
            &[("Version", VERSION.to_owned())],
        ),
    }
}

fn token_destination(out: Option<&std::path::Path>) -> Result<(), Failure> {
    if out.is_none() && !io::stdout().is_terminal() {
        return Err(Failure::new(
            "could not print the bearer token",
            "raw credentials can only be displayed on a terminal",
            "Supply --out FILE.",
        ));
    }
    Ok(())
}

fn token_failure(error: asrv_server::ServerError) -> Failure {
    let next = match error {
        asrv_server::ServerError::PrincipalExists => {
            "Use asrv token rotate to create a successor key."
        }
        asrv_server::ServerError::PrincipalKeyInvalid
        | asrv_server::ServerError::PrincipalKeyMissing => {
            "Check the key ID, label and machine ID."
        }
        _ => "Check data and output file permissions.",
    };
    Failure::new(
        "could not update the bearer registry",
        error.to_string(),
        next,
    )
}

fn output_token(cli: &Cli, title: &str, created: asrv_server::CreatedToken) -> Result<(), Failure> {
    let Some(token) = created.token else {
        return output(
            cli,
            title,
            &json!({"keyId":created.key_id}),
            &[("Key ID", created.key_id.clone())],
        );
    };
    let written = if cli.json {
        output_json(&json!({"keyId":created.key_id,"token":token}))
    } else {
        writeln!(io::stdout().lock(), "{token}").map_err(Failure::io)
    };
    written
        .and_then(|()| io::stdout().lock().flush().map_err(Failure::io))
        .map_err(|_| {
            Failure::new(
                "could not print the bearer token",
                format!("delivery failed for key {}", created.key_id),
                "Revoke the undelivered key, then use asrv token rotate --label LABEL --out FILE to create its replacement.",
            )
        })
}

fn env_value(key: &str) -> Option<String> {
    std::env::var(key).ok()
}

fn output_json(value: &impl Serialize) -> Result<(), Failure> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, value).map_err(|_| {
        Failure::new(
            "could not write JSON output",
            "serialization or output failed",
            "Check the output stream.",
        )
    })?;
    writeln!(stdout).map_err(Failure::io)
}

fn output(
    cli: &Cli,
    title: &str,
    value: &impl Serialize,
    rows: &[(&str, String)],
) -> Result<(), Failure> {
    if cli.json {
        return output_json(value);
    }
    let mut stdout = io::stdout().lock();
    let tty = stdout.is_terminal();
    let color = resolve_color(
        Some(cli.color.as_str()),
        &stream_env(tty, env_value),
        "asrv",
    )
    .unwrap_or(false);
    let mut report = Report::new(
        stream_width(tty, None, env_value),
        ascii_markers(env_value, cli.ascii),
        ReportOptions::default(),
    );
    report
        .header("asrv", title, None)
        .kv(rows, 2, &KvOptions::default());
    let lines = report
        .render(color)
        .map_err(|error| Failure::new("could not format output", error, "Retry with --json."))?;
    for line in lines {
        writeln!(stdout, "{line}").map_err(Failure::io)?;
    }
    Ok(())
}

fn report_error(cli: &Cli, failure: &Failure) {
    let mut stderr = io::stderr().lock();
    let tty = stderr.is_terminal();
    let color = resolve_color(
        Some(cli.color.as_str()),
        &stream_env(tty, env_value),
        "asrv",
    )
    .unwrap_or(false);
    let options = ErrorOptions {
        next: Some(failure.next.to_owned()),
        tty,
        ascii: ascii_markers(env_value, cli.ascii),
    };
    if let Ok(lines) = error_spans(
        "asrv",
        failure.what,
        &failure.why,
        &options,
        stream_width(tty, None, env_value),
    ) {
        for line in lines {
            if let Ok(line) = paint(&line, color, &Styles::new()) {
                let _ = writeln!(stderr, "{line}");
            }
        }
    }
}

use std::io::{self, IsTerminal, Write};

use asrv_server::digest::{DigestResponse, window_seconds};
use clap::Args;
use staix_cli_output::{
    KvOptions, Report, ReportOptions, TableCell, TableOptions, ascii_markers, resolve_color,
    stream_env, stream_width,
};

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    cli::Cli,
};

#[derive(Args)]
pub struct DigestCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    /// Reporting interval such as 1h, 7d or 2w (maximum 365d).
    #[arg(long, default_value = "7d")]
    window: String,
}

pub async fn run(cli: &Cli, command: &DigestCommand) -> Result<(), Failure> {
    if window_seconds(&command.window).is_none() {
        return Err(Failure::new(
            "could not build the digest",
            "--window must be a positive duration such as 1h, 7d or 2w, no more than 365d",
            "Supply a supported --window value.",
        ));
    }
    let client = ApiClient::new(&command.connection)?;
    let mut url = client.url("/v1/insights/digest")?;
    url.query_pairs_mut().append_pair("window", &command.window);
    let digest: DigestResponse = client.get(url).await.map_err(|error| error.failure())?;
    if cli.json {
        return crate::output(cli, "Digest", &digest, &[]);
    }
    let lines = render_report(cli, &digest)?;
    let mut stdout = io::stdout().lock();
    for line in lines {
        writeln!(stdout, "{line}").map_err(Failure::io)?;
    }
    Ok(())
}

fn render_report(cli: &Cli, digest: &DigestResponse) -> Result<Vec<String>, Failure> {
    let stdout = io::stdout();
    let tty = stdout.is_terminal();
    let color = resolve_color(
        Some(cli.color.as_str()),
        &stream_env(tty, crate::env_value),
        "asrv",
    )
    .unwrap_or(false);
    let mut report = Report::new(
        stream_width(tty, None, crate::env_value),
        ascii_markers(crate::env_value, cli.ascii),
        ReportOptions::default(),
    );
    report.header(
        "asrv",
        "digest",
        Some(&format!("{} since {}", digest.window, digest.since)),
    );
    report.kv(
        &[("Generated", digest.generated_at.as_str())],
        2,
        &KvOptions::default(),
    );

    for group in &digest.groups {
        report.section(&format!("Insight group {}", group.id), None);
        report.kv(
            &[
                ("Projects", group.projects.join(", ")),
                ("Scopes", group.scopes.join(", ")),
            ],
            2,
            &KvOptions::default(),
        );

        report.section("Throughput", None);
        report.kv(
            &[
                (
                    "Completed",
                    count(group.throughput.completed, group.throughput.known_completed),
                ),
                (
                    "Cancelled",
                    count(group.throughput.cancelled, group.throughput.known_cancelled),
                ),
            ],
            2,
            &KvOptions::default(),
        );
        if group.throughput.by_class.is_empty() {
            report
                .line("No completed or cancelled task rows in this window.")
                .map_err(format_failure)?;
        } else {
            let rows = group
                .throughput
                .by_class
                .iter()
                .map(|row| {
                    vec![
                        cell(row.class.as_deref().unwrap_or("unknown")),
                        cell(&row.completed.to_string()),
                        cell(&row.cancelled.to_string()),
                    ]
                })
                .collect::<Vec<_>>();
            table(&mut report, &["Class", "Completed", "Cancelled"], rows)?;
        }

        report.section("Usage by provider and model", None);
        if group.usage.is_empty() {
            report
                .line("No usage rows in this window.")
                .map_err(format_failure)?;
        } else {
            let rows = group
                .usage
                .iter()
                .map(|row| {
                    vec![
                        cell(row.provider.as_deref().unwrap_or("unknown")),
                        cell(row.served_model.as_deref().unwrap_or("unknown")),
                        cell(&row.events.to_string()),
                        cell(&token_count(row.input_tokens, row.input_token_unknown_rows)),
                        cell(&token_count(
                            row.output_tokens,
                            row.output_token_unknown_rows,
                        )),
                        cell(&token_count(row.total_tokens, row.total_token_unknown_rows)),
                        cell(
                            &row.spend_usd
                                .map(|value| format!("{value:.4}"))
                                .unwrap_or_else(|| "unknown".into()),
                        ),
                    ]
                })
                .collect::<Vec<_>>();
            table(
                &mut report,
                &[
                    "Provider",
                    "Model",
                    "Events",
                    "Input tokens",
                    "Output tokens",
                    "Total tokens",
                    "Spend USD",
                ],
                rows,
            )?;
        }

        report.section("Top recurring failure clusters", None);
        if group.failure_clusters.is_empty() {
            report
                .line("No supported failure clusters.")
                .map_err(format_failure)?;
        } else {
            let rows = group
                .failure_clusters
                .iter()
                .map(|row| {
                    vec![
                        cell(&row.candidate_id),
                        cell(&row.kind),
                        cell(&row.status),
                        cell(&row.occurrences.to_string()),
                        cell(&row.task_count.to_string()),
                        cell(&row.pull_request_count.to_string()),
                        cell(&row.source_refs.join(", ")),
                    ]
                })
                .collect::<Vec<_>>();
            table(
                &mut report,
                &[
                    "Candidate",
                    "Kind",
                    "Status",
                    "Occurrences",
                    "Tasks",
                    "PRs",
                    "Sources",
                ],
                rows,
            )?;
        }

        report.section("Pending consolidation proposals", None);
        if group.consolidation_proposals.is_empty() {
            report
                .line("No pending consolidation proposals.")
                .map_err(format_failure)?;
        } else {
            let rows = group
                .consolidation_proposals
                .iter()
                .map(|row| {
                    vec![
                        cell(&row.id.to_string()),
                        cell(&row.project),
                        cell(&row.created_at),
                        cell(
                            &row.margin
                                .map(|value| format!("{value:.3}"))
                                .unwrap_or_else(|| "unknown".into()),
                        ),
                    ]
                })
                .collect::<Vec<_>>();
            table(
                &mut report,
                &["Proposal", "Project", "Created", "Margin"],
                rows,
            )?;
        }

        report.section("Stalled tasks by collector machine", None);
        if group.stalled_tasks.is_empty() {
            report.line("No stalled tasks.").map_err(format_failure)?;
        } else {
            let rows = group
                .stalled_tasks
                .iter()
                .map(|row| {
                    vec![
                        cell(&row.project),
                        cell(&row.task_id.to_string()),
                        cell(&row.state),
                        cell(row.class.as_deref().unwrap_or("unknown")),
                        cell(row.last_event.as_deref().unwrap_or("unknown")),
                        cell(&row.last_updated_at),
                        cell(&row.machine_id),
                    ]
                })
                .collect::<Vec<_>>();
            table(
                &mut report,
                &[
                    "Project",
                    "Task",
                    "State",
                    "Class",
                    "Last event",
                    "Last update",
                    "Machine ID",
                ],
                rows,
            )?;
        }

        report.section("Unknown data", None);
        report.kv(
            &[
                (
                    "Unknown task states",
                    group.unknown_current_task_states.to_string(),
                ),
                (
                    "Task event rows",
                    group.unknown_metadata.task_event_rows.to_string(),
                ),
                (
                    "Task state rows",
                    group.unknown_metadata.task_state_rows.to_string(),
                ),
                (
                    "Task class rows",
                    group.unknown_metadata.task_class_rows.to_string(),
                ),
                (
                    "Task timestamp rows",
                    group.unknown_metadata.task_timestamp_rows.to_string(),
                ),
                (
                    "Usage provider rows",
                    group.unknown_metadata.usage_provider_rows.to_string(),
                ),
                (
                    "Served model rows",
                    group.unknown_metadata.usage_model_rows.to_string(),
                ),
                (
                    "Usage timestamp rows",
                    group.unknown_metadata.usage_timestamp_rows.to_string(),
                ),
            ],
            2,
            &KvOptions::default(),
        );
    }
    report.render(color).map_err(format_failure)
}

fn table(report: &mut Report, headers: &[&str], rows: Vec<Vec<TableCell>>) -> Result<(), Failure> {
    report
        .table(headers, &rows, None, &TableOptions::default())
        .map(|_| ())
        .map_err(format_failure)
}

fn cell(value: &str) -> TableCell {
    TableCell::from(value.to_owned())
}

fn format_failure(error: String) -> Failure {
    Failure::new(
        "could not format digest output",
        error,
        "Retry with --json.",
    )
}

fn count(total: Option<u64>, known: u64) -> String {
    total.map_or_else(
        || format!("unknown ({known} known)"),
        |total| total.to_string(),
    )
}

fn token_count(total: Option<u64>, unknown: u64) -> String {
    total.map_or_else(
        || format!("unknown ({unknown} rows)"),
        |total| total.to_string(),
    )
}

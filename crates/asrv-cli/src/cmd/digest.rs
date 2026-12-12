use std::io::{self, Write};

use asrv_server::digest::{
    ConsolidationProposal, DigestResponse, FailureCluster, InsightGroupDigest, ModelUsage,
    StalledTask, window_seconds,
};
use clap::Args;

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
    writeln!(io::stdout().lock(), "{}", render_markdown(&digest)).map_err(Failure::io)
}

fn render_markdown(digest: &DigestResponse) -> String {
    let mut out = format!(
        "# asrv digest\n\nWindow: `{}`\n\nSince: `{}`\n\nGenerated: `{}`\n",
        cell(&digest.window),
        cell(&digest.since),
        cell(&digest.generated_at)
    );
    for group in &digest.groups {
        out.push_str(&format!(
            "\n## insightGroup `{}`\n\nScopes: {}\n\n",
            cell(&group.id),
            group
                .scopes
                .iter()
                .map(|scope| format!("`{}`", cell(scope)))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        render_throughput(&mut out, group);
        render_usage(&mut out, &group.usage);
        render_failure_clusters(&mut out, &group.failure_clusters);
        render_consolidations(&mut out, &group.consolidation_proposals);
        render_stalled_tasks(&mut out, &group.stalled_tasks);
        out.push_str(&format!(
            "Unknown task states: {}\n\nUnknown metadata rows: task event {}, task state {}, task class {}, usage provider {}, served model {}\n",
            group.unknown_current_task_states,
            group.unknown_metadata.task_event_rows,
            group.unknown_metadata.task_state_rows,
            group.unknown_metadata.task_class_rows,
            group.unknown_metadata.usage_provider_rows,
            group.unknown_metadata.usage_model_rows
        ));
    }
    out
}

fn render_throughput(out: &mut String, group: &InsightGroupDigest) {
    out.push_str("### Throughput\n\n");
    out.push_str(&format!(
        "- Completed: {}\n- Cancelled: {}\n\n",
        count(group.throughput.completed, group.throughput.known_completed),
        count(group.throughput.cancelled, group.throughput.known_cancelled)
    ));
    if group.throughput.by_class.is_empty() {
        out.push_str("No completed or cancelled task rows in this window.\n\n");
        return;
    }
    out.push_str("| Class | Completed | Cancelled |\n| --- | ---: | ---: |\n");
    for row in &group.throughput.by_class {
        out.push_str(&format!(
            "| {} | {} | {} |\n",
            row.class
                .as_deref()
                .map(cell)
                .unwrap_or_else(|| "unknown".into()),
            row.completed,
            row.cancelled
        ));
    }
    out.push('\n');
}

fn render_usage(out: &mut String, usage: &[ModelUsage]) {
    out.push_str("### Tokens and spend by provider and model\n\n");
    if usage.is_empty() {
        out.push_str("No usage rows in this window.\n\n");
        return;
    }
    out.push_str("| Provider | Served model | Input tokens | Output tokens | Total tokens | Spend USD |\n| --- | --- | ---: | ---: | ---: | ---: |\n");
    for row in usage {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | unknown (not recorded) |\n",
            option_cell(row.provider.as_deref()),
            option_cell(row.served_model.as_deref()),
            token_count(row.input_tokens, row.input_token_unknown_rows),
            token_count(row.output_tokens, row.output_token_unknown_rows),
            token_count(row.total_tokens, row.total_token_unknown_rows)
        ));
    }
    out.push('\n');
}

fn render_failure_clusters(out: &mut String, clusters: &[FailureCluster]) {
    out.push_str("### Top recurring failure clusters\n\n");
    if clusters.is_empty() {
        out.push_str("No supported failure clusters.\n\n");
        return;
    }
    out.push_str("| Candidate | Kind | Status | Occurrences | Tasks | PRs | Sources |\n| --- | --- | --- | ---: | ---: | ---: | --- |\n");
    for row in clusters {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | {} | {} |\n",
            cell(&row.candidate_id),
            cell(&row.kind),
            cell(&row.status),
            row.occurrences,
            row.task_count,
            row.pull_request_count,
            row.source_refs
                .iter()
                .map(|reference| format!("`{}`", cell(reference)))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    out.push('\n');
}

fn render_consolidations(out: &mut String, proposals: &[ConsolidationProposal]) {
    out.push_str("### Pending consolidation proposals\n\n");
    if proposals.is_empty() {
        out.push_str("No pending consolidation proposals.\n\n");
        return;
    }
    out.push_str("| Proposal | Project | Created | Margin |\n| ---: | --- | --- | --- |\n");
    for row in proposals {
        out.push_str(&format!(
            "| {} | `{}` | `{}` | {} |\n",
            row.id,
            cell(&row.project),
            cell(&row.created_at),
            row.margin
                .map(|margin| format!("{margin:.3}"))
                .unwrap_or_else(|| "unknown".into())
        ));
    }
    out.push('\n');
}

fn render_stalled_tasks(out: &mut String, tasks: &[StalledTask]) {
    out.push_str("### Stalled cross-machine tasks\n\n");
    if tasks.is_empty() {
        out.push_str("No stalled cross-machine tasks.\n\n");
        return;
    }
    out.push_str("| Project | Task | State | Class | Last update | Machines |\n| --- | ---: | --- | --- | --- | ---: |\n");
    for row in tasks {
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | `{}` | {} |\n",
            cell(&row.project),
            row.task_id,
            cell(&row.state),
            option_cell(row.class.as_deref()),
            cell(&row.last_updated_at),
            row.machine_count
        ));
    }
    out.push('\n');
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

fn option_cell(value: Option<&str>) -> String {
    value.map(cell).unwrap_or_else(|| "unknown".into())
}

fn cell(value: &str) -> String {
    value.replace('|', "\\|").replace(['\n', '\r'], " ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use asrv_server::digest::{ClassThroughput, Throughput, UnknownMetadata};

    #[test]
    fn markdown_matches_the_digest_golden() {
        let digest = DigestResponse {
            generated_at: "2026-12-12T00:00:00Z".into(),
            window: "7d".into(),
            since: "2026-12-05T00:00:00Z".into(),
            groups: vec![InsightGroupDigest {
                id: "group-hash".into(),
                scopes: vec!["project:local:fixture".into()],
                projects: vec!["local:fixture".into()],
                throughput: Throughput {
                    completed: None,
                    known_completed: 0,
                    cancelled: None,
                    known_cancelled: 0,
                    by_class: vec![ClassThroughput {
                        class: None,
                        completed: 0,
                        cancelled: 0,
                    }],
                },
                unknown_metadata: UnknownMetadata {
                    task_event_rows: 2,
                    task_state_rows: 2,
                    task_class_rows: 2,
                    usage_provider_rows: 1,
                    usage_model_rows: 1,
                },
                usage: vec![ModelUsage {
                    provider: None,
                    served_model: None,
                    events: 1,
                    input_tokens: Some(12),
                    input_token_unknown_rows: 0,
                    output_tokens: Some(5),
                    output_token_unknown_rows: 0,
                    total_tokens: Some(17),
                    total_token_unknown_rows: 0,
                    spend_usd: None,
                    spend_status: "not_recorded".into(),
                }],
                failure_clusters: vec![],
                consolidation_proposals: vec![],
                stalled_tasks: vec![],
                unknown_current_task_states: 2,
            }],
        };
        assert_eq!(
            render_markdown(&digest),
            include_str!("../../tests/fixtures/asrv-digest.md")
        );
    }
}

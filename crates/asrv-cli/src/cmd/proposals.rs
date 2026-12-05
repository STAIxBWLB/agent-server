#[path = "proposals/export.rs"]
pub(crate) mod export;

use asrv_storage::ProposalTarget;
use clap::{Args, Subcommand};
use serde_json::Value;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Subcommand)]
pub enum ProposalsCommand {
    /// List a page of model-derived proposals.
    List(ListCommand),
    /// Export pending vmem proposals as portable JSON.
    Export(export::ExportCommand),
}

#[derive(Args)]
pub struct ListCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    #[arg(long, value_parser = ["amem", "vmem"])]
    target: String,
    #[arg(long)]
    scope: String,
    #[arg(long, default_value = "pending", value_parser = ["pending", "pulled", "applied", "rejected", "stale"])]
    status: String,
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..=asrv_storage::MAX_PROPOSAL_PAGE as i64))]
    limit: u32,
    #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
    after_id: Option<i64>,
}

pub async fn run(cli: &Cli, command: &ProposalsCommand) -> Result<(), Failure> {
    let command = match command {
        ProposalsCommand::List(command) => command,
        ProposalsCommand::Export(command) => return export::run(command).await,
    };
    let target = match command.target.as_str() {
        "amem" => ProposalTarget::Amem,
        "vmem" => ProposalTarget::Vmem,
        _ => unreachable!("clap validates the proposal target"),
    };
    if !target.valid_scope(&command.scope) {
        let next = match target {
            ProposalTarget::Amem => "Pass the amem project ID with --scope.",
            ProposalTarget::Vmem => {
                "Pass a vault ID with --scope, using letters, digits, '.', '_' or '-'."
            }
        };
        return Err(Failure::new(
            "could not list proposals",
            "invalid --scope for the target",
            next,
        ));
    }
    let client = ApiClient::new(&command.connection)?;
    let mut url = client.url("/v1/proposals")?;
    {
        let mut query = url.query_pairs_mut();
        query
            .append_pair("target", &command.target)
            .append_pair("scope", &command.scope)
            .append_pair("status", &command.status)
            .append_pair("limit", &command.limit.to_string());
        if let Some(after_id) = command.after_id {
            query.append_pair("afterId", &after_id.to_string());
        }
    }
    let page: Value = client.get(url).await.map_err(|error| error.failure())?;
    let invalid = || crate::api_client::ApiError::InvalidBody.failure();
    let items = page["items"].as_array().ok_or_else(invalid)?;
    let mut rows = vec![("Count", items.len().to_string())];
    for item in items {
        let id = item["id"].as_i64().ok_or_else(invalid)?;
        let kind: asrv_storage::ProposalKind =
            serde_json::from_value(item["kind"].clone()).map_err(|_| invalid())?;
        let status: asrv_storage::ProposalStatus =
            serde_json::from_value(item["status"].clone()).map_err(|_| invalid())?;
        let kind = serde_json::to_value(kind).expect("proposal kind serializes");
        rows.push((
            "Proposal",
            format!(
                "{id}  {}  {}",
                kind.as_str().expect("string kind"),
                status.as_str()
            ),
        ));
    }
    if let Some(next_id) = page["nextAfterId"].as_i64() {
        rows.push(("Next --after-id", next_id.to_string()));
    }
    output(cli, "Proposals", &page, &rows)
}

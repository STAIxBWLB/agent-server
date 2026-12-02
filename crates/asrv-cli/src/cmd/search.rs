use asrv_server::{SearchMode, SearchRequest, SearchScope, ingest::WirePrivacy};
use clap::{Args, ValueEnum};
use serde_json::Value;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Clone, Copy, ValueEnum)]
enum Scope {
    Amem,
    Vmem,
    All,
}
#[derive(Clone, Copy, ValueEnum)]
enum Mode {
    Hybrid,
    Lexical,
    Semantic,
}

#[derive(Args)]
pub struct SearchCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    query: String,
    #[arg(long, value_enum, default_value = "all")]
    scope: Scope,
    #[arg(long, value_enum, default_value = "hybrid")]
    mode: Mode,
    #[arg(long)]
    project: Option<String>,
    #[arg(long)]
    vault: Option<String>,
    #[arg(long, default_value_t = 20)]
    limit: usize,
    /// Allow off-prem query embedding after screening.
    #[arg(long)]
    standard: bool,
}

pub async fn run(cli: &Cli, cmd: &SearchCommand) -> Result<(), Failure> {
    let client = ApiClient::new(&cmd.connection)?;
    let body = SearchRequest {
        query: cmd.query.clone(),
        scope: match cmd.scope {
            Scope::Amem => SearchScope::Amem,
            Scope::Vmem => SearchScope::Vmem,
            Scope::All => SearchScope::All,
        },
        mode: match cmd.mode {
            Mode::Hybrid => SearchMode::Hybrid,
            Mode::Lexical => SearchMode::Lexical,
            Mode::Semantic => SearchMode::Semantic,
        },
        project_id: cmd.project.clone(),
        vault_id: cmd.vault.clone(),
        limit: Some(cmd.limit),
        privacy_tier: cmd.standard.then_some(WirePrivacy::Standard),
    };
    let response: Value = client
        .post(
            client.url("/v1/search")?,
            serde_json::to_vec(&body).expect("search request is serializable"),
        )
        .await
        .map_err(|error| error.failure())?;
    let mut fields = Vec::new();
    if let Some(degraded) = response["degraded"].as_str() {
        fields.push(("Degraded", degraded.to_owned()));
    }
    if let Some(hits) = response["hits"].as_array() {
        for hit in hits {
            fields.push(("Result", hit["snippet"].as_str().unwrap_or("").to_owned()));
        }
    }
    output(cli, "Search results", &response, &fields)
}

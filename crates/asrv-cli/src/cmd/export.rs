use std::{
    collections::HashSet,
    io::{self, Write},
};

use asrv_index::{ScreenPolicy, screen_identifier};
use asrv_server::{adec_dataset::RouteOutcome, ingest::valid_project_id};
use clap::Subcommand;

use crate::{
    Failure,
    api_client::{ApiClient, ApiError, ConnectionArgs},
};

#[derive(Subcommand)]
pub enum ExportCommand {
    /// Write one project's applied route outcomes as agent-decide v1 JSONL.
    AdecDataset {
        #[arg(long, value_name = "ID")]
        project: String,
        #[command(flatten)]
        connection: ConnectionArgs,
    },
}

pub async fn run(command: &ExportCommand) -> Result<(), Failure> {
    let ExportCommand::AdecDataset {
        project,
        connection,
    } = command;
    let policy = ScreenPolicy::default();
    if !valid_project_id(project) || !screen_identifier(project, &policy) {
        return Err(Failure::new(
            "could not export route outcomes",
            "invalid or sensitive project identifier",
            "Supply a screened project ID with --project.",
        ));
    }
    let client = ApiClient::new(connection)?;
    let mut url = client.url("/v1/export/adec-dataset")?;
    url.query_pairs_mut().append_pair("projectId", project);
    let rows: Vec<RouteOutcome> = client.get(url).await.map_err(|error| match error {
        ApiError::Response {
            status: 401 | 403, ..
        } => Failure::new(
            "could not export route outcomes",
            "owner authentication failed",
            "Supply an owner bearer token with --token-file.",
        ),
        other => other.failure(),
    })?;
    // Validate the entire response before anything reaches a redirected file.
    let mut ids = HashSet::new();
    if !rows
        .iter()
        .all(|row| row.valid(&policy) && ids.insert(row.id()))
    {
        return Err(Failure::new(
            "could not export route outcomes",
            "invalid or duplicate route outcome in the server response",
            "Check the server version and screening policy before retrying.",
        ));
    }
    let mut stdout = io::stdout().lock();
    for row in rows {
        serde_json::to_writer(&mut stdout, &row).map_err(|err| Failure::io(err.into()))?;
        writeln!(stdout).map_err(Failure::io)?;
    }
    stdout.flush().map_err(Failure::io)
}

use std::{
    collections::HashSet,
    io::{self, BufWriter, Seek, Write},
};

use asrv_index::{ScreenPolicy, screen_identifier};
use asrv_server::{
    adec_dataset::{DatasetPage, RouteOutcome},
    ingest::valid_project_id,
};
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

#[derive(serde::Deserialize)]
#[serde(untagged)]
enum ExportResponse {
    Complete(Vec<RouteOutcome>),
    Page(DatasetPage),
}

fn export_error(error: ApiError) -> Failure {
    match error {
        ApiError::Response {
            status: 401 | 403, ..
        } => Failure::new(
            "could not export route outcomes",
            "owner authentication failed",
            "Supply an owner bearer token with --token-file.",
        ),
        ApiError::Response {
            code: Some(code), ..
        } if code == "invalid_dataset_cursor" => invalid_cursor(),
        ApiError::Response {
            code: Some(code), ..
        } if code == "dataset_changed" => Failure::new(
            "could not export route outcomes",
            "the route evidence for this snapshot is no longer available",
            "Restart the export from the first page to use a new snapshot.",
        ),
        other => other.failure(),
    }
}

fn invalid_cursor() -> Failure {
    Failure::new(
        "could not export route outcomes",
        "the server returned an invalid, repeated or expired export cursor",
        "Restart the export against the same server and project.",
    )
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

    // Keep stdout empty on a late refusal. Large exports spill to a private
    // temporary file instead of retaining every deserialized row in memory.
    let mut staged = tempfile::spooled_tempfile(1024 * 1024);
    let mut cursors = HashSet::new();
    let mut last_id = String::new();
    let mut request = url.clone();
    loop {
        let response: ExportResponse = client.get(request).await.map_err(export_error)?;
        let (rows, next) = match response {
            ExportResponse::Complete(rows) if cursors.is_empty() => (rows, None),
            ExportResponse::Complete(_) => return Err(invalid_cursor()),
            ExportResponse::Page(page) => (page.rows, page.next_cursor),
        };
        let mut writer = BufWriter::new(&mut staged);
        for row in rows {
            if !row.valid(&policy) || row.id() <= last_id.as_str() {
                return Err(Failure::new(
                    "could not export route outcomes",
                    "invalid or duplicate route outcome in the server response",
                    "Check the server version, ID order and screening policy before retrying.",
                ));
            }
            row.id().clone_into(&mut last_id);
            serde_json::to_writer(&mut writer, &row).map_err(|err| Failure::io(err.into()))?;
            writeln!(writer).map_err(Failure::io)?;
        }
        writer.flush().map_err(Failure::io)?;
        let Some(cursor) = next else { break };
        if cursor.len() != 32
            || !cursor.bytes().all(|c| c.is_ascii_hexdigit())
            || !cursors.insert(cursor.clone())
        {
            return Err(invalid_cursor());
        }
        request = url.clone();
        request.query_pairs_mut().append_pair("cursor", &cursor);
    }
    staged.rewind().map_err(Failure::io)?;
    let mut stdout = io::stdout().lock();
    io::copy(&mut staged, &mut stdout).map_err(Failure::io)?;
    stdout.flush().map_err(Failure::io)
}

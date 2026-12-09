use asrv_server::StudyTakeoverRequest;
use asrv_storage::StudyTakeover;
use clap::Subcommand;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Subcommand)]
pub enum StudyCommand {
    /// Transfer a study to a machine. Requires an owner bearer token.
    Takeover {
        #[command(flatten)]
        connection: ConnectionArgs,
        #[arg(long)]
        study: String,
        #[arg(long)]
        machine: String,
    },
}

pub async fn run(cli: &Cli, command: &StudyCommand) -> Result<(), Failure> {
    let StudyCommand::Takeover {
        connection,
        study,
        machine,
    } = command;
    let client = ApiClient::new(connection)?;
    let request = StudyTakeoverRequest {
        study_id: study.clone(),
        machine_id: machine.clone(),
    };
    let body = serde_json::to_vec(&request).expect("serializable study takeover request");
    let audit: StudyTakeover = client
        .post(client.url("/v1/studies/takeover")?, body)
        .await
        .map_err(|error| error.failure())?;
    output(
        cli,
        "Study ownership transferred",
        &audit,
        &[
            ("Study", audit.study_id.clone()),
            ("Previous machine", audit.previous_machine_id.clone()),
            ("New machine", audit.machine_id.clone()),
        ],
    )
}

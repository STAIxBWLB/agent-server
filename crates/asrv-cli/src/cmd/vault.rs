use asrv_server::VaultTakeoverRequest;
use asrv_storage::VaultTakeover;
use clap::Subcommand;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Subcommand)]
pub enum VaultCommand {
    /// Transfer an indexed vault to a machine. Requires an administrator.
    Takeover {
        #[command(flatten)]
        connection: ConnectionArgs,
        #[arg(long)]
        vault: String,
        #[arg(long)]
        machine: String,
    },
}

pub async fn run(cli: &Cli, command: &VaultCommand) -> Result<(), Failure> {
    let VaultCommand::Takeover {
        connection,
        vault,
        machine,
    } = command;
    let client = ApiClient::new(connection)?;
    let request = VaultTakeoverRequest {
        vault_id: vault.clone(),
        machine_id: machine.clone(),
    };
    let body = serde_json::to_vec(&request).expect("serializable vault takeover request");
    let audit: VaultTakeover = client
        .post(client.url("/v1/vaults/takeover")?, body)
        .await
        .map_err(|error| error.failure())?;
    output(
        cli,
        "Vault ownership transferred",
        &audit,
        &[
            ("Vault", audit.vault_id.clone()),
            (
                "Previous machine",
                audit
                    .previous_machine_id
                    .clone()
                    .unwrap_or_else(|| "quarantined".into()),
            ),
            ("New machine", audit.machine_id.clone()),
        ],
    )
}

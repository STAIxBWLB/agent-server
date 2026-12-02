use asrv_server::{DeltaResponse, ingest::valid_id};
use clap::Args;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
};

#[derive(Args)]
pub struct VmemSyncCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    vault: String,
    #[arg(long)]
    namespace: String,
    #[arg(long, default_value_t = 0)]
    since: i64,
}

pub async fn run(cmd: &VmemSyncCommand) -> Result<(), Failure> {
    if !valid_id(&cmd.vault) {
        return Err(Failure::new(
            "invalid vault ID",
            "expected a vault identifier",
            "Supply a valid vault ID.",
        ));
    }
    let client = ApiClient::new(&cmd.connection)?;
    let mut url = client.url(&format!("/v1/vmem/{}/enrichment-delta", cmd.vault))?;
    url.query_pairs_mut()
        .append_pair("namespace", &cmd.namespace)
        .append_pair("since", &cmd.since.to_string());
    let response: DeltaResponse = client.get(url).await.map_err(|error| error.failure())?;
    crate::output_json(&response)
}

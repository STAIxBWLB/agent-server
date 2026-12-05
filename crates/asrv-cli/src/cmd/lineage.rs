use asrv_storage::LineageGraph;
use clap::Args;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Args)]
pub struct LineageCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    reference: String,
    /// Add typed scope keys to the traversal (requires an owner key).
    #[arg(long = "scope")]
    scopes: Vec<String>,
}

pub async fn run(cli: &Cli, cmd: &LineageCommand) -> Result<(), Failure> {
    let client = ApiClient::new(&cmd.connection)?;
    let mut url = client.url("/v1/lineage")?;
    url.query_pairs_mut().append_pair("ref", &cmd.reference);
    if !cmd.scopes.is_empty() {
        url.query_pairs_mut().append_pair(
            "scopes",
            &serde_json::to_string(&cmd.scopes).expect("scope keys are serializable"),
        );
    }
    let graph: LineageGraph = client.get(url).await.map_err(|error| error.failure())?;
    let mut fields = vec![
        ("Truncated", graph.truncated.to_string()),
        ("Scope boundary", graph.boundary.to_string()),
    ];
    fields.extend(
        graph
            .nodes
            .iter()
            .map(|node| ("Node", format!("{} ({})", node.reference, node.scope.key()))),
    );
    for &(from, to) in &graph.edges {
        let (Some(from), Some(to)) = (graph.nodes.get(from), graph.nodes.get(to)) else {
            return Err(crate::api_client::ApiError::InvalidBody.failure());
        };
        fields.push((
            "Edge",
            format!(
                "{} ({}) -> {} ({})",
                from.reference,
                from.scope.key(),
                to.reference,
                to.scope.key()
            ),
        ));
    }
    output(cli, "Lineage", &graph, &fields)
}

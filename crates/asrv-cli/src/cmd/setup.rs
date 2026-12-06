use serde_json::json;

use crate::{Failure, cli::Cli, output};

pub fn run(cli: &Cli) -> Result<(), Failure> {
    let entry = json!({"command":"asrv","args":["mcp"]});
    let command = "asuite sync --tools asrv";
    let setup = json!({"mcpServers":{"asrv":entry},"syncCommand":command});
    output(
        cli,
        "Agent server setup",
        &setup,
        &[
            ("MCP entry", entry.to_string()),
            ("Register with agent-suite", command.into()),
        ],
    )
}

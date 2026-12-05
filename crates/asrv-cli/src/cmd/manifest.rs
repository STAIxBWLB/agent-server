use serde_json::{Value, json};

use crate::{Failure, VERSION, output_json};

pub const MCP_ENV: [&str; 4] = [
    "ASRV_ENDPOINT",
    "ASRV_TOKEN_FILE",
    "ASRV_ACCESS_CLIENT_ID_FILE",
    "ASRV_ACCESS_CLIENT_SECRET_FILE",
];

pub fn run() -> Result<(), Failure> {
    let manifest: Value = json!({
        "name":"asrv",
        "version":VERSION,
        "supported":true,
        "mcp":{"server":"asrv","env":MCP_ENV,"tools":asrv_server::mcp::manifest_tools()},
        "consolePlugin":{"path":"console/plugin.ts","api":1},
        "skills":[{"name":"asrv","path":"skills/asrv/SKILL.md"}]
    });
    output_json(&manifest)
}

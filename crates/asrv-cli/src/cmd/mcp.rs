use std::io::{self, BufRead, Read, Write};

use asrv_server::mcp::{MAX_MESSAGE, dispatch, parse_error};
use clap::Args;
use serde_json::Value;

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
};

#[derive(Args)]
pub struct McpCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
}

pub async fn run(command: &McpCommand) -> Result<(), Failure> {
    let client = ApiClient::new(&command.connection)?;
    let mut input = io::stdin().lock();
    let mut output = io::stdout().lock();
    let mut line = Vec::new();
    loop {
        line.clear();
        let size = (&mut input)
            .take((MAX_MESSAGE + 1) as u64)
            .read_until(b'\n', &mut line)
            .map_err(Failure::io)?;
        if size == 0 {
            return Ok(());
        }
        if size > MAX_MESSAGE {
            return Err(Failure::new(
                "MCP input refused",
                "the request exceeds 64 KiB",
                "Send smaller newline-delimited JSON-RPC requests.",
            ));
        }
        let client = &client;
        let reply = match serde_json::from_slice::<Value>(&line) {
            Ok(message) => {
                dispatch(message, |call| async move {
                    let (path, query) = call
                        .path
                        .split_once('?')
                        .map_or((call.path.as_str(), None), |(path, query)| {
                            (path, Some(query))
                        });
                    let mut url = client.url(path).map_err(|_| ())?;
                    url.set_query(query);
                    match call.body {
                        Some(body) => client.post(url, body.to_string().into_bytes()).await,
                        None => client.get(url).await,
                    }
                    .map_err(|_| ())
                })
                .await
            }
            Err(_) => Some(parse_error()),
        };
        if let Some(reply) = reply {
            serde_json::to_writer(&mut output, &reply)
                .map_err(io::Error::other)
                .map_err(Failure::io)?;
            writeln!(output).map_err(Failure::io)?;
            output.flush().map_err(Failure::io)?;
        }
    }
}

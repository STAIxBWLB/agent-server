use std::io::{self, BufRead, Read, Write};

use asrv_server::mcp::{ApiFailure, MAX_MESSAGE, dispatch, parse_error, size_error};
use clap::Args;
use serde_json::Value;

use crate::{
    Failure,
    api_client::{ApiClient, ApiError, ConnectionArgs},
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
            .take((MAX_MESSAGE + 2) as u64)
            .read_until(b'\n', &mut line)
            .map_err(Failure::io)?;
        if size == 0 {
            return Ok(());
        }
        let terminated = line.ends_with(b"\n");
        if terminated {
            line.pop();
            if line.ends_with(b"\r") {
                line.pop();
            }
        }
        let oversized = line.len() > MAX_MESSAGE;
        if oversized && !terminated {
            input.skip_until(b'\n').map_err(Failure::io)?;
        }
        let client = &client;
        let reply = if oversized {
            Some(size_error())
        } else {
            match serde_json::from_slice::<Value>(&line) {
                Ok(message) => {
                    dispatch(message, |call| async move {
                        let (path, query) = call
                            .path
                            .split_once('?')
                            .map_or((call.path.as_str(), None), |(path, query)| {
                                (path, Some(query))
                            });
                        let mut url = client
                            .url(path)
                            .map_err(|failure| ApiFailure::transport(&failure.why, failure.next))?;
                        url.set_query(query);
                        match call.body {
                            Some(body) => client.post(url, body.to_string().into_bytes()).await,
                            None => client.get(url).await,
                        }
                        .map_err(tool_failure)
                    })
                    .await
                }
                Err(_) => Some(parse_error()),
            }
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

fn tool_failure(error: ApiError) -> ApiFailure {
    match error {
        ApiError::Response {
            status,
            code,
            cause,
            next_step,
        } => ApiFailure::response(status, code, cause, next_step),
        ApiError::Unreachable => ApiFailure::transport(
            "The asrv server did not respond.",
            "Check the endpoint and server status, then retry.",
        ),
        ApiError::InvalidBody => ApiFailure::transport(
            "The asrv API response was invalid or too large.",
            "Check the server and request a smaller page.",
        ),
    }
}

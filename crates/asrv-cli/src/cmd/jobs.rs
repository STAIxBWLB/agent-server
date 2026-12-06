use clap::{Args, Subcommand};
use serde_json::Value;

use crate::{
    Failure,
    api_client::{ApiClient, ApiError, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Subcommand)]
pub enum JobsCommand {
    /// List dead-lettered jobs with their error class and reason.
    List(ListCommand),
    /// Queue a dead-lettered job again with a few more attempts.
    Retry(RetryCommand),
}

#[derive(Args)]
pub struct ListCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=200))]
    limit: u32,
}

#[derive(Args)]
pub struct RetryCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    #[arg(value_parser = clap::value_parser!(i64).range(1..))]
    id: i64,
}

pub async fn run(cli: &Cli, command: &JobsCommand) -> Result<(), Failure> {
    match command {
        JobsCommand::List(command) => list(cli, command).await,
        JobsCommand::Retry(command) => retry(cli, command).await,
    }
}

async fn list(cli: &Cli, command: &ListCommand) -> Result<(), Failure> {
    let client = ApiClient::new(&command.connection)?;
    let mut url = client.url("/v1/jobs")?;
    url.query_pairs_mut()
        .append_pair("state", "dead_letter")
        .append_pair("limit", &command.limit.to_string());
    let page: Value = client.get(url).await.map_err(|error| error.failure())?;
    let invalid = || ApiError::InvalidBody.failure();
    let jobs = page["jobs"].as_array().ok_or_else(invalid)?;
    let mut rows = vec![("Dead letters", jobs.len().to_string())];
    for job in jobs {
        let (Some(id), Some(kind), Some(attempts), Some(reason), Some(error_class)) = (
            job["id"].as_i64(),
            job["kind"].as_str(),
            job["attempts"].as_u64(),
            job["reason"].as_str(),
            job["errorClass"].as_str(),
        ) else {
            return Err(invalid());
        };
        rows.push((
            "Job",
            format!("{id}  {kind}  {reason} ({error_class})  attempts {attempts}"),
        ));
    }
    output(cli, "Dead-letter jobs", &page, &rows)
}

async fn retry(cli: &Cli, command: &RetryCommand) -> Result<(), Failure> {
    let client = ApiClient::new(&command.connection)?;
    let url = client.url(&format!("/v1/jobs/{}/retry", command.id))?;
    let result: Value = client
        .post(url, b"{}".to_vec())
        .await
        .map_err(|error| error.failure())?;
    if result["id"] != command.id || result["state"] != "queued" {
        return Err(ApiError::InvalidBody.failure());
    }
    output(
        cli,
        "Job queued for retry",
        &result,
        &[("Job", command.id.to_string()), ("State", "queued".into())],
    )
}

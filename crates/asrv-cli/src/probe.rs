use std::time::Duration;

use reqwest::{Response, StatusCode, Url, redirect::Policy};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::Failure;

const MAX_PROBE_BYTES: usize = 16 * 1024;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Health {
    pub ok: bool,
    pub version: String,
    pub storage: String,
    pub schema_version: u64,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub uptime_seconds: u64,
    pub schema_version: u64,
    pub machine_count: u64,
    pub storage_size_bytes: u64,
    pub jobs: JobCounts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vmem_enrichment: Option<EnrichmentStatus>,
}

#[derive(Deserialize, Serialize)]
pub struct EnrichmentStatus {
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobCounts {
    pub queued: u64,
    pub leased: u64,
    pub failed: u64,
    pub dead_letter: u64,
}

fn endpoint_failure(why: impl Into<String>) -> Failure {
    Failure::new("probe failed", why, "Check the server and --endpoint.")
}

pub(crate) fn endpoint_url(endpoint: &str, route: &str) -> Result<Url, Failure> {
    let mut url = Url::parse(endpoint).map_err(|_| endpoint_failure("invalid endpoint URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(endpoint_failure(
            "use an HTTP or HTTPS base URL without credentials, a query, or a fragment",
        ));
    }
    let path = format!("{}{route}", url.path().trim_end_matches('/'));
    url.set_path(&path);
    Ok(url)
}

pub async fn get<T: DeserializeOwned>(
    endpoint: &str,
    route: &str,
    token: Option<&str>,
    access: &crate::api_client::AccessArgs,
) -> Result<T, Failure> {
    let url = endpoint_url(endpoint, route)?;
    let headers = access.headers()?;
    if token.is_some() || !headers.is_empty() {
        crate::api_client::require_secure_url(&url)?;
    }
    // Direct probes must never forward a bearer credential via a process proxy
    // or an endpoint-controlled redirect.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .no_proxy()
        .redirect(Policy::none())
        .build()
        .map_err(|_| endpoint_failure("could not initialize the HTTP client"))?;
    let mut request = client.get(url).headers(headers);
    if let Some(token) = token {
        request = request.bearer_auth(token);
    }
    let response = request
        .send()
        .await
        .map_err(|_| endpoint_failure("the endpoint did not respond"))?;
    if response.status() == StatusCode::UNAUTHORIZED {
        return Err(Failure::new(
            "probe failed",
            "the server rejected authentication",
            "Check the bearer token and any configured Access service-token files.",
        ));
    }
    if response.status() != StatusCode::OK {
        return Err(endpoint_failure(format!(
            "server returned HTTP {}",
            response.status().as_u16()
        )));
    }
    read_body(response).await
}

async fn read_body<T: DeserializeOwned>(mut response: Response) -> Result<T, Failure> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| endpoint_failure("could not read the response"))?
    {
        if chunk.len() > MAX_PROBE_BYTES - body.len() {
            return Err(endpoint_failure("response exceeds the probe size limit"));
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| endpoint_failure("unexpected response format"))
}

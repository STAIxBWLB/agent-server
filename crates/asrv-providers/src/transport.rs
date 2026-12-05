use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use reqwest::{Client, RequestBuilder, StatusCode, Url, header::HeaderValue, redirect::Policy};
use serde::de::DeserializeOwned;

use crate::ProviderError;

pub(crate) fn load_config<T: Default + DeserializeOwned>(
    data_dir: &Path,
) -> Result<T, ProviderError> {
    match fs::read(data_dir.join("config.json")) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map_err(|_| ProviderError::Config("invalid JSON or provider fields in config.json")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(T::default()),
        Err(_) => Err(ProviderError::Config("cannot read config.json")),
    }
}

pub(crate) fn override_providers<T: DeserializeOwned>(
    providers: &mut BTreeMap<String, T>,
    variable: &'static str,
) -> Result<(), ProviderError> {
    if let Some(value) = env::var_os(variable) {
        *providers = value
            .to_str()
            .and_then(|value| serde_json::from_str(value).ok())
            .ok_or(ProviderError::Config(variable))?;
    }
    Ok(())
}

pub(crate) fn resolve_key_file(data_dir: &Path, key_file: &mut Option<PathBuf>) {
    if let Some(path) = key_file
        && path.is_relative()
    {
        *path = data_dir.join(&*path);
    }
}

pub(crate) fn endpoint(raw: &str, on_prem: bool, route: &[&str]) -> Result<Url, ProviderError> {
    let invalid_url = ProviderError::Config("endpoint must be an absolute HTTP(S) URL");
    let mut endpoint = Url::parse(raw).map_err(|_| invalid_url)?;
    let host = endpoint
        .host_str()
        .ok_or(ProviderError::Config("endpoint host is required"))?;
    let loopback = host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if !matches!(endpoint.scheme(), "http" | "https") {
        return Err(ProviderError::Config(
            "endpoint scheme must be HTTP or HTTPS",
        ));
    }
    if !on_prem && endpoint.scheme() == "http" && !loopback {
        return Err(ProviderError::Config(
            "off-prem endpoints outside loopback require HTTPS",
        ));
    }
    if !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(ProviderError::Config(
            "endpoint must not contain credentials, a query, or a fragment",
        ));
    }
    endpoint
        .path_segments_mut()
        .map_err(|_| ProviderError::Config("endpoint path cannot be extended"))?
        .pop_if_empty()
        .extend(route);
    Ok(endpoint)
}

pub(crate) fn http_client(timeout: Duration) -> Result<Client, ProviderError> {
    Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .timeout(timeout)
        .build()
        .map_err(|_| ProviderError::Config("cannot initialize the HTTP client"))
}

pub(crate) async fn credential(path: Option<&Path>) -> Result<Option<HeaderValue>, ProviderError> {
    let Some(path) = path else {
        return Ok(None);
    };
    let path = path.to_path_buf();
    let mut value = tokio::task::spawn_blocking(move || {
        let key = fs::read_to_string(path).map_err(|_| ProviderError::Credential)?;
        if key.trim().is_empty() {
            return Err(ProviderError::Credential);
        }
        reqwest::header::HeaderValue::from_str(&format!("Bearer {}", key.trim()))
            .map_err(|_| ProviderError::Credential)
    })
    .await
    .map_err(|_| ProviderError::Credential)??;
    value.set_sensitive(true);
    Ok(Some(value))
}

pub(crate) async fn decode_response<T: DeserializeOwned>(
    request: RequestBuilder,
    limit: usize,
) -> Result<T, ProviderError> {
    let mut response = request.send().await.map_err(|_| ProviderError::Request)?;
    let status = response.status();
    if !status.is_success() {
        return Err(match status {
            StatusCode::BAD_REQUEST
            | StatusCode::PAYLOAD_TOO_LARGE
            | StatusCode::UNPROCESSABLE_ENTITY => ProviderError::InputRejected(status),
            StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => ProviderError::Request,
            status if status.is_server_error() => ProviderError::Upstream(status),
            status => ProviderError::Client(status),
        });
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ProviderError::Request)? {
        if chunk.len() > limit - bytes.len() {
            return Err(ProviderError::Response);
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| ProviderError::Response)
}

pub(crate) fn pinned(value: &str) -> bool {
    if value.is_empty()
        || value.len() > 512
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-:/@+".contains(&b))
    {
        return false;
    }
    let lower = value.to_ascii_lowercase();
    lower != "latest"
        && !["-latest", ":latest", "@latest", "/latest"]
            .iter()
            .any(|suffix| lower.ends_with(suffix))
}

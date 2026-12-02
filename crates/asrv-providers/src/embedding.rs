use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use reqwest::{Client, StatusCode, Url, redirect::Policy};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Error, Debug)]
pub enum ProviderError {
    #[error("embedding provider configuration: {0}")]
    Config(&'static str),
    #[error("embedding provider rejected an input (HTTP {0})")]
    InputRejected(StatusCode),
    #[error("embedding provider rejected the request (HTTP {0})")]
    Client(StatusCode),
    #[error("embedding credentials could not be read")]
    Credential,
    #[error("embedding provider request failed")]
    Request,
    #[error("embedding provider returned HTTP {0}")]
    Upstream(StatusCode),
    #[error("embedding provider returned an invalid response")]
    Response,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingConfig {
    #[serde(default)]
    pub embedding_providers: BTreeMap<String, ProviderConfig>,
}

impl EmbeddingConfig {
    pub fn load(data_dir: &Path) -> Result<Self, ProviderError> {
        let mut config: Self = match fs::read(data_dir.join("config.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| {
                ProviderError::Config("invalid JSON or provider fields in config.json")
            })?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Self::default(),
            Err(_) => return Err(ProviderError::Config("cannot read config.json")),
        };
        if let Some(value) = env::var_os("ASRV_EMBEDDING_PROVIDERS") {
            config.embedding_providers = value
                .to_str()
                .and_then(|value| serde_json::from_str(value).ok())
                .ok_or(ProviderError::Config(
                    "invalid JSON or provider fields in ASRV_EMBEDDING_PROVIDERS",
                ))?;
        }
        for provider in config.embedding_providers.values_mut() {
            if let Some(key_file) = &mut provider.key_file
                && key_file.is_relative()
            {
                *key_file = data_dir.join(&*key_file);
            }
        }
        Ok(config)
    }

    pub fn provider(mut self, name: &str) -> Result<EmbeddingProvider, ProviderError> {
        EmbeddingProvider::new(self.embedding_providers.remove(name).ok_or(
            ProviderError::Config("requested provider is not configured"),
        )?)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderConfig {
    pub endpoint: String,
    pub model: String,
    pub version: String,
    pub dimensions: usize,
    pub on_prem: bool,
    pub key_file: Option<PathBuf>,
}

pub struct EmbeddingInput<'a> {
    pub text: &'a str,
    pub privacy_tier: PrivacyTier,
}

#[derive(Clone, Copy)]
pub enum ItemFailure {
    EmptyInput,
    InputRejected,
    InvalidVector,
}

pub enum EmbedItem {
    Written(Vec<f32>),
    SkippedOffPrem,
    Failed(ItemFailure),
}

pub struct EmbedOutcome {
    pub upstream_model: Option<String>,
    /// One outcome per input, in input order.
    pub items: Vec<EmbedItem>,
}

pub struct EmbeddingProvider {
    config: ProviderConfig,
    endpoint: Url,
    client: Client,
}

#[derive(Serialize)]
struct Request<'a> {
    model: &'a str,
    input: Vec<&'a str>,
}

#[derive(Deserialize)]
struct Response {
    model: String,
    data: Vec<ResponseItem>,
}

#[derive(Deserialize)]
struct ResponseItem {
    index: usize,
    embedding: Vec<f32>,
}

impl EmbeddingProvider {
    pub fn new(config: ProviderConfig) -> Result<Self, ProviderError> {
        let invalid_url = ProviderError::Config("endpoint must be an absolute HTTP(S) URL");
        let mut endpoint = Url::parse(&config.endpoint).map_err(|_| invalid_url)?;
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
        if !config.on_prem && endpoint.scheme() == "http" && !loopback {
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
        let namespace = EmbeddingNamespace {
            model: &config.model,
            version: &config.version,
            dimensions: config.dimensions,
        };
        namespace.validate().map_err(|error| match error {
            asrv_index::IndexError::Invalid(reason) => ProviderError::Config(reason),
            _ => ProviderError::Config("invalid embedding namespace"),
        })?;
        endpoint
            .path_segments_mut()
            .map_err(|_| ProviderError::Config("endpoint path cannot be extended"))?
            .pop_if_empty()
            .push("embeddings");
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| ProviderError::Config("cannot initialize the HTTP client"))?;
        Ok(Self {
            config,
            endpoint,
            client,
        })
    }

    pub fn namespace(&self) -> EmbeddingNamespace<'_> {
        EmbeddingNamespace {
            model: &self.config.model,
            version: &self.config.version,
            dimensions: self.config.dimensions,
        }
    }

    pub fn on_prem(&self) -> bool {
        self.config.on_prem
    }

    pub async fn embed(&self, input: &[EmbeddingInput<'_>]) -> Result<EmbedOutcome, ProviderError> {
        let mut items = Vec::with_capacity(input.len());
        let mut eligible = Vec::new();
        for (index, item) in input.iter().enumerate() {
            items.push(
                if !self.on_prem() && item.privacy_tier != PrivacyTier::Standard {
                    EmbedItem::SkippedOffPrem
                } else if item.text.trim().is_empty() {
                    EmbedItem::Failed(ItemFailure::EmptyInput)
                } else {
                    eligible.push((index, item.text));
                    EmbedItem::Failed(ItemFailure::InputRejected)
                },
            );
        }
        let mut outcome = EmbedOutcome {
            upstream_model: None,
            items,
        };
        if eligible.is_empty() {
            return Ok(outcome);
        }

        let credential = self.credential().await?;
        let mut batches = vec![eligible.as_slice()];
        let mut server_error = None;
        while let Some(batch) = batches.pop() {
            let response = match self.request(batch, credential.as_ref()).await {
                Ok(response) => response,
                Err(ProviderError::InputRejected(_) | ProviderError::Upstream(_))
                    if batch.len() > 1 =>
                {
                    let (left, right) = batch.split_at(batch.len() / 2);
                    batches.extend([right, left]);
                    continue;
                }
                Err(ProviderError::InputRejected(_)) => continue,
                Err(ProviderError::Upstream(status)) => {
                    server_error = Some(status);
                    continue;
                }
                Err(error) => return Err(error),
            };
            if outcome
                .upstream_model
                .as_ref()
                .is_some_and(|model| *model != response.model)
            {
                return Err(ProviderError::Response);
            }
            let mut seen = vec![false; batch.len()];
            for item in response.data {
                let (slot, _) = batch.get(item.index).ok_or(ProviderError::Response)?;
                if std::mem::replace(&mut seen[item.index], true) {
                    return Err(ProviderError::Response);
                }
                outcome.items[*slot] = match normalize(item.embedding, self.config.dimensions) {
                    Some(values) => EmbedItem::Written(values),
                    None => EmbedItem::Failed(ItemFailure::InvalidVector),
                };
            }
            outcome.upstream_model = Some(response.model);
        }
        if let Some(status) = server_error
            && outcome.upstream_model.is_none()
        {
            return Err(ProviderError::Upstream(status));
        }
        Ok(outcome)
    }

    async fn credential(&self) -> Result<Option<reqwest::header::HeaderValue>, ProviderError> {
        let Some(path) = &self.config.key_file else {
            return Ok(None);
        };
        let path = path.clone();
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

    async fn request(
        &self,
        batch: &[(usize, &str)],
        credential: Option<&reqwest::header::HeaderValue>,
    ) -> Result<Response, ProviderError> {
        let mut request = self.client.post(self.endpoint.clone()).json(&Request {
            model: &self.config.model,
            input: batch.iter().map(|(_, text)| *text).collect(),
        });
        if let Some(value) = credential {
            request = request.header(reqwest::header::AUTHORIZATION, value);
        }
        let mut response = request.send().await.map_err(|_| ProviderError::Request)?;
        let status = response.status();
        if !status.is_success() {
            return Err(match status {
                StatusCode::BAD_REQUEST
                | StatusCode::PAYLOAD_TOO_LARGE
                | StatusCode::UNPROCESSABLE_ENTITY => ProviderError::InputRejected(status),
                StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_MANY_REQUESTS => {
                    ProviderError::Request
                }
                status if status.is_server_error() => ProviderError::Upstream(status),
                status => ProviderError::Client(status),
            });
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| ProviderError::Request)? {
            if chunk.len() > MAX_RESPONSE_BYTES - bytes.len() {
                return Err(ProviderError::Response);
            }
            bytes.extend_from_slice(&chunk);
        }
        let response: Response =
            serde_json::from_slice(&bytes).map_err(|_| ProviderError::Response)?;
        if response.model.trim().is_empty()
            || response.model.len() > 512
            || response.model.chars().any(char::is_control)
            || response.data.len() != batch.len()
        {
            return Err(ProviderError::Response);
        }
        EmbeddingNamespace {
            model: &response.model,
            ..self.namespace()
        }
        .validate()
        .map_err(|_| ProviderError::Response)?;
        Ok(response)
    }
}

fn normalize(mut values: Vec<f32>, dimensions: usize) -> Option<Vec<f32>> {
    let norm = values
        .iter()
        .map(|&value| f64::from(value).powi(2))
        .sum::<f64>()
        .sqrt();
    if values.len() != dimensions || norm == 0.0 || !norm.is_finite() {
        return None;
    }
    for value in &mut values {
        *value = (f64::from(*value) / norm) as f32;
    }
    Some(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(endpoint: &str, model: &str) -> ProviderConfig {
        ProviderConfig {
            endpoint: endpoint.into(),
            model: model.into(),
            version: "1".into(),
            dimensions: 2,
            on_prem: false,
            key_file: None,
        }
    }

    #[test]
    fn off_prem_http_requires_loopback_and_provider_requires_pinned_model() {
        assert!(EmbeddingProvider::new(config("http://example.test/v1", "example-2")).is_err());
        assert!(
            EmbeddingProvider::new(config("http://127.0.0.1:12121/v1", "Example-LATEST")).is_err()
        );
        assert!(EmbeddingProvider::new(config("http://[::1]:12121/v1", "example-2")).is_ok());
        assert!(EmbeddingProvider::new(config("https://example.test/v1", "example-2")).is_ok());
    }
    #[test]
    fn configuration_errors_name_the_cause_without_echoing_payloads() {
        let cases = [
            (
                "http://example.test/v1",
                "example-2",
                "outside loopback require HTTPS",
            ),
            (
                "http://127.0.0.1:12121/v1",
                "Example-LATEST",
                "must be pinned",
            ),
            (
                "https://example.test/v1?test-marker",
                "example-2",
                "must not contain credentials, a query, or a fragment",
            ),
        ];
        for (endpoint, model, cause) in cases {
            let error = EmbeddingProvider::new(config(endpoint, model))
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains(cause));
            assert!(!error.contains(endpoint));
            assert!(!error.contains(model));
        }
        let error = EmbeddingConfig::default()
            .provider("unknown-provider")
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("requested provider is not configured"));
        assert!(!error.contains("unknown-provider"));
    }
}

use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    time::Duration,
};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use reqwest::{Client, Url, redirect::Policy};
use serde::{Deserialize, Serialize};
use thiserror::Error;

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Error, Debug)]
pub enum ProviderError {
    #[error("embedding provider configuration is missing or invalid")]
    Config,
    #[error("embedding credentials could not be read")]
    Credential,
    #[error("embedding provider request failed")]
    Request,
    #[error("embedding provider returned an invalid response")]
    Response,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingConfig {
    #[serde(default)]
    pub embedding_providers: BTreeMap<String, ProviderConfig>,
    pub active_embedding: Option<String>,
}

impl EmbeddingConfig {
    pub fn load(data_dir: &Path) -> Result<Self, ProviderError> {
        let mut config: Self = match fs::read(data_dir.join("config.json")) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|_| ProviderError::Config)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Self::default(),
            Err(_) => return Err(ProviderError::Config),
        };
        if let Some(value) = env::var_os("ASRV_EMBEDDING_PROVIDERS") {
            config.embedding_providers =
                serde_json::from_str(value.to_str().ok_or(ProviderError::Config)?)
                    .map_err(|_| ProviderError::Config)?;
        }
        if let Some(value) = env::var_os("ASRV_ACTIVE_EMBEDDING") {
            config.active_embedding = Some(value.into_string().map_err(|_| ProviderError::Config)?);
        }
        Ok(config)
    }

    pub fn provider(mut self, name: &str) -> Result<EmbeddingProvider, ProviderError> {
        EmbeddingProvider::new(
            self.embedding_providers
                .remove(name)
                .ok_or(ProviderError::Config)?,
        )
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

pub struct EmbedOutcome {
    pub upstream_model: Option<String>,
    /// One slot per input. Restricted inputs skipped by the fence have no vector.
    pub vectors: Vec<Option<Vec<f32>>>,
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
        let mut endpoint = Url::parse(&config.endpoint).map_err(|_| ProviderError::Config)?;
        let host = endpoint.host_str().ok_or(ProviderError::Config)?;
        let loopback = host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if !matches!(endpoint.scheme(), "http" | "https")
            || (!config.on_prem && endpoint.scheme() == "http" && !loopback)
            || !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err(ProviderError::Config);
        }
        let namespace = EmbeddingNamespace {
            model: &config.model,
            version: &config.version,
            dimensions: config.dimensions,
        };
        namespace.validate().map_err(|_| ProviderError::Config)?;
        endpoint
            .path_segments_mut()
            .map_err(|_| ProviderError::Config)?
            .pop_if_empty()
            .push("embeddings");
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| ProviderError::Config)?;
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
        let mut outcome = EmbedOutcome {
            upstream_model: None,
            vectors: vec![None; input.len()],
        };
        let mut positions = Vec::new();
        let mut texts = Vec::new();
        for (index, item) in input.iter().enumerate() {
            if self.on_prem() || item.privacy_tier == PrivacyTier::Standard {
                positions.push(index);
                texts.push(item.text);
            }
        }
        if texts.is_empty() {
            return Ok(outcome);
        }

        let mut request = self.client.post(self.endpoint.clone()).json(&Request {
            model: &self.config.model,
            input: texts,
        });
        if let Some(path) = &self.config.key_file {
            let key = fs::read_to_string(path).map_err(|_| ProviderError::Credential)?;
            if key.trim().is_empty() {
                return Err(ProviderError::Credential);
            }
            request = request.bearer_auth(key.trim());
        }
        let mut response = request.send().await.map_err(|_| ProviderError::Request)?;
        if !response.status().is_success() {
            return Err(ProviderError::Request);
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
            || response.data.len() != positions.len()
        {
            return Err(ProviderError::Response);
        }
        for item in response.data {
            let slot = positions.get(item.index).ok_or(ProviderError::Response)?;
            if outcome.vectors[*slot].is_some() {
                return Err(ProviderError::Response);
            }
            outcome.vectors[*slot] = Some(normalize(item.embedding, self.config.dimensions)?);
        }
        outcome.upstream_model = Some(response.model);
        Ok(outcome)
    }
}

fn normalize(mut values: Vec<f32>, dimensions: usize) -> Result<Vec<f32>, ProviderError> {
    let norm = values
        .iter()
        .map(|&value| f64::from(value).powi(2))
        .sum::<f64>()
        .sqrt();
    if values.len() != dimensions || norm == 0.0 || !norm.is_finite() {
        return Err(ProviderError::Response);
    }
    for value in &mut values {
        *value = (f64::from(*value) / norm) as f32;
    }
    Ok(values)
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
}

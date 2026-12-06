use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use asrv_index::{EmbeddingNamespace, PrivacyTier};
use reqwest::{Client, StatusCode, Url};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::transport::{
    ProviderOverride, credential, decode_response, endpoint, http_client, load_config,
    override_providers, resolve_key_file,
};

const MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Error, Debug)]
pub enum ProviderError {
    #[error("provider configuration: {0}")]
    Config(&'static str),
    #[error("provider rejected an input (HTTP {0})")]
    InputRejected(StatusCode),
    #[error("provider rejected the request (HTTP {0})")]
    Client(StatusCode),
    #[error("provider credentials could not be read")]
    Credential,
    #[error("provider request failed")]
    Request,
    #[error("provider request should be retried (HTTP {0})")]
    RetryableStatus(StatusCode),
    #[error("provider returned HTTP {0}")]
    Upstream(StatusCode),
    #[error("provider returned an invalid response")]
    Response,
    #[error("provider_model_mismatch")]
    ModelMismatch,
    #[error("invalid provider input")]
    InvalidInput,
    #[error("could not record LLM usage")]
    UsageLog,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingConfig {
    #[serde(default)]
    pub embedding_providers: BTreeMap<String, ProviderConfig>,
}

impl EmbeddingConfig {
    pub fn load(data_dir: &Path) -> Result<Self, ProviderError> {
        let mut config: Self = load_config(data_dir)?;
        override_providers(&mut config.embedding_providers, ProviderOverride::Embedding)?;
        for provider in config.embedding_providers.values_mut() {
            resolve_key_file(data_dir, &mut provider.key_file);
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
        let endpoint = endpoint(&config.endpoint, config.on_prem, &["embeddings"])?;
        let namespace = EmbeddingNamespace {
            model: &config.model,
            version: &config.version,
            dimensions: config.dimensions,
        };
        namespace.validate().map_err(|error| match error {
            asrv_index::IndexError::Invalid(reason) => ProviderError::Config(reason),
            _ => ProviderError::Config("invalid embedding namespace"),
        })?;
        let client = http_client(Duration::from_secs(10))?;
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
        credential(self.config.key_file.as_deref()).await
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
        let response: Response = decode_response(request, MAX_RESPONSE_BYTES).await?;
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

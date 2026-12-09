use std::{
    fs::File,
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};

use clap::Args;
use reqwest::{
    Client, Response, Url,
    header::{HeaderMap, HeaderValue},
    redirect::Policy,
};
use serde::de::DeserializeOwned;

use crate::{Failure, probe::endpoint_url};

#[derive(Args)]
pub struct ConnectionArgs {
    #[arg(long, env = "ASRV_ENDPOINT", default_value = "http://127.0.0.1:8790")]
    pub endpoint: String,
    #[arg(long, env = "ASRV_TOKEN_FILE")]
    pub token_file: Option<PathBuf>,
    #[command(flatten)]
    pub access: AccessArgs,
}

#[derive(Args, Default)]
pub struct AccessArgs {
    #[arg(
        long,
        env = "ASRV_ACCESS_CLIENT_ID_FILE",
        requires = "access_client_secret_file"
    )]
    access_client_id_file: Option<PathBuf>,
    #[arg(
        long,
        env = "ASRV_ACCESS_CLIENT_SECRET_FILE",
        requires = "access_client_id_file"
    )]
    access_client_secret_file: Option<PathBuf>,
}

impl AccessArgs {
    pub(crate) fn headers(&self) -> Result<HeaderMap, Failure> {
        let mut headers = HeaderMap::new();
        match (&self.access_client_id_file, &self.access_client_secret_file) {
            (None, None) => {}
            (Some(id), Some(secret)) => {
                headers.insert("cf-access-client-id", access_header(id)?);
                headers.insert("cf-access-client-secret", access_header(secret)?);
            }
            _ => return Err(access_failure()),
        }
        Ok(headers)
    }
}

fn access_failure() -> Failure {
    Failure::new(
        "could not read Cloudflare Access credentials",
        "the service-token pair is incomplete or a credential file is invalid",
        "Supply readable --access-client-id-file and --access-client-secret-file.",
    )
}

fn access_header(path: &Path) -> Result<HeaderValue, Failure> {
    let file = File::open(path).map_err(|_| access_failure())?;
    if !file.metadata().map_err(|_| access_failure())?.is_file() {
        return Err(access_failure());
    }
    let mut raw = String::new();
    file.take(2049)
        .read_to_string(&mut raw)
        .map_err(|_| access_failure())?;
    let value = raw.trim_end_matches(['\r', '\n']);
    if raw.len() > 2048 || value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_graphic()) {
        return Err(access_failure());
    }
    let mut header = HeaderValue::from_str(value).map_err(|_| access_failure())?;
    header.set_sensitive(true);
    Ok(header)
}

pub(crate) fn require_secure_url(url: &Url) -> Result<(), Failure> {
    let loopback = url.host_str().is_some_and(|host| {
        host.eq_ignore_ascii_case("localhost")
            || host
                .trim_matches(['[', ']'])
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    });
    if url.scheme() == "http" && !loopback {
        return Err(Failure::new(
            "invalid server endpoint",
            "plain HTTP is limited to loopback",
            "Use an HTTPS endpoint.",
        ));
    }
    Ok(())
}

pub struct ApiClient {
    endpoint: String,
    client: Client,
    token: Option<String>,
    access: HeaderMap,
}

pub enum ApiError {
    Unreachable,
    Response {
        status: u16,
        code: Option<String>,
        cause: Option<String>,
        next_step: Option<String>,
    },
    InvalidBody,
}

impl ApiError {
    pub fn failure(self) -> Failure {
        let next = match &self {
            Self::Response {
                status: 409,
                code: Some(code),
                ..
            } if code == "revision_conflict" => {
                "Re-run asrv push to read the latest server cursor."
            }
            Self::Response {
                code: Some(code), ..
            } if matches!(
                code.as_str(),
                "amem_attribution_mismatch" | "amem_hash_mismatch" | "invalid_amem_entry"
            ) =>
            {
                "Check the source with amem project export and retry with a supported amem version."
            }
            Self::Response {
                code: Some(code), ..
            } if code == "amem_reconciliation_superseded" => {
                "Re-run asrv push --amem-reconcile for a fresh export."
            }
            Self::Response {
                code: Some(code), ..
            } if code == "invalid_screen_policy" => {
                "Correct denyPaths and piiPatterns in the server's config.json, then re-run asrv rescreen."
            }
            Self::Response {
                code: Some(code), ..
            } if code == "machine_forbidden" => {
                "Use a bearer key for the attributed machine, or an owner key for mixed-machine pushes."
            }
            Self::Response {
                code: Some(code), ..
            } => match code.as_str() {
                "ares_ownership_conflict" => {
                    "Push from the collector already bound to the study. To transfer ownership, use asrv study takeover when available."
                }
                "invalid_ares_cursor" => {
                    "Rerun asrv push with agent-research v0.10.0 and a complete study stream."
                }
                "cursor_conflict" => "Rerun asrv push to read the current snapshot state.",
                "vault_quarantined" | "vault_machine_forbidden" => {
                    "Use the owning machine key, or have an administrator run asrv vault takeover --vault V --machine NEW."
                }
                "vault_machine_key_required" => {
                    "Create a machine key with asrv token rotate --machine-id and re-run asrv push."
                }
                "vault_unclaimed" => "Push the vault with its machine key to establish ownership.",
                "invalid_lineage_query" => {
                    "Supply a canonical ref and check the typed --scope keys."
                }
                "lineage_scope_forbidden" => "Use an owner bearer key or omit --scope.",
                "lineage_ref_missing" => "Check the reference or push the source again.",
                "lineage_ref_ambiguous" => "Use a unique reference from the desired source.",
                "invalid_insight_groups" => "Check insightGroups in the server config.json.",
                "lineage_unavailable" => "Check server storage health and retry.",
                "dead_letter_not_found" => {
                    "Run asrv jobs list to find a dead-lettered job ID; the job may already be queued or completed."
                }
                "retry_ceiling_reached" => {
                    "The job spent the 30-attempt ceiling for this revision and recipe. Push a new note revision or change the provider recipe to queue a fresh job."
                }
                "invalid_job_query" => {
                    "List jobs with state=dead_letter and a limit from 1 to 200."
                }
                _ => "Check the endpoint, authentication and server status.",
            },
            _ => "Check the endpoint, authentication and server status.",
        };
        let why = match self {
            Self::Unreachable => "the server did not respond".into(),
            Self::Response {
                status,
                code: Some(code),
                ..
            } => {
                format!("server returned HTTP {status} ({code})")
            }
            Self::Response {
                status, code: None, ..
            } => format!("server returned HTTP {status}"),
            Self::InvalidBody => "server returned an invalid or oversized response".into(),
        };
        Failure::new("agent-server request failed", why, next)
    }
}

impl ApiClient {
    pub fn new(args: &ConnectionArgs) -> Result<Self, Failure> {
        let token = args
            .token_file
            .as_deref()
            .map(asrv_server::read_token)
            .transpose()
            .map_err(|error| {
                Failure::new(
                    "could not read authentication",
                    error.to_string(),
                    "Supply a readable --token-file.",
                )
            })?;
        let client = Client::builder()
            .timeout(Duration::from_secs(15))
            .no_proxy()
            .redirect(Policy::none())
            .build()
            .map_err(|_| {
                Failure::new(
                    "could not create HTTP client",
                    "HTTP configuration failed",
                    "Check system TLS configuration.",
                )
            })?;
        Ok(Self {
            endpoint: args.endpoint.clone(),
            client,
            token,
            access: args.access.headers()?,
        })
    }

    pub fn url(&self, route: &str) -> Result<Url, Failure> {
        let url = endpoint_url(&self.endpoint, route)?;
        require_secure_url(&url)?;
        Ok(url)
    }

    pub async fn get<T: DeserializeOwned>(&self, url: Url) -> Result<T, ApiError> {
        self.send(self.client.get(url)).await
    }

    pub async fn post<T: DeserializeOwned>(&self, url: Url, body: Vec<u8>) -> Result<T, ApiError> {
        self.send(
            self.client
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body),
        )
        .await
    }

    async fn send<T: DeserializeOwned>(
        &self,
        mut request: reqwest::RequestBuilder,
    ) -> Result<T, ApiError> {
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        let response = request
            .headers(self.access.clone())
            .send()
            .await
            .map_err(|_| ApiError::Unreachable)?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = read_body::<ErrorBody>(response, 4096)
                .await
                .unwrap_or_default();
            let code = body.error.filter(|code| {
                !code.is_empty()
                    && code.len() <= 64
                    && code
                        .bytes()
                        .all(|byte| byte.is_ascii_lowercase() || byte == b'_')
            });
            return Err(ApiError::Response {
                status,
                code,
                cause: body.cause,
                next_step: body.next_step,
            });
        }
        read_body(response, 16 * 1024 * 1024).await
    }
}

#[derive(Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ErrorBody {
    error: Option<String>,
    cause: Option<String>,
    next_step: Option<String>,
}

async fn read_body<T: DeserializeOwned>(
    mut response: Response,
    limit: usize,
) -> Result<T, ApiError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| ApiError::Unreachable)? {
        if body.len() + chunk.len() > limit {
            return Err(ApiError::InvalidBody);
        }
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| ApiError::InvalidBody)
}

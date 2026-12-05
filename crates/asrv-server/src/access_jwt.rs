use std::{
    collections::{HashMap, HashSet},
    env::{self, VarError},
    time::{Duration, Instant},
};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use reqwest::{Client, Url, redirect::Policy};
use serde::Deserialize;
use tokio::sync::Mutex;

use crate::ServerError;

const MAX_TOKEN_BYTES: usize = 8 * 1024;
const MAX_JWKS_BYTES: usize = 64 * 1024;
const MAX_KEYS: usize = 32;
const CACHE_TTL: Duration = Duration::from_secs(300);
const REFRESH_INTERVAL: Duration = Duration::from_secs(30);
const FETCH_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct AccessVerifier {
    client: Client,
    endpoint: Url,
    validation: Validation,
    subjects: Option<HashSet<String>>,
    cache: Mutex<Cache>,
}

struct Cache {
    keys: HashMap<String, DecodingKey>,
    expires: Instant,
    next_refresh: Instant,
}

#[derive(Deserialize)]
struct KeySet {
    keys: Vec<Jwk>,
}

#[derive(Deserialize)]
struct Jwk {
    kid: String,
    kty: String,
    alg: Option<String>,
    #[serde(rename = "use")]
    usage: Option<String>,
    n: Option<String>,
    e: Option<String>,
}

type Claims = serde_json::Map<String, serde_json::Value>;

impl AccessVerifier {
    pub(crate) async fn from_env() -> Result<Option<Self>, ServerError> {
        let subjects = match env::var("ASRV_ACCESS_SUBJECTS") {
            Ok(raw) => Some(parse_subjects(&raw)?),
            Err(VarError::NotPresent) => None,
            Err(_) => return Err(ServerError::AccessConfiguration),
        };
        let (team, audience) = match (env::var("ASRV_ACCESS_TEAM"), env::var("ASRV_ACCESS_AUD")) {
            (Err(VarError::NotPresent), Err(VarError::NotPresent)) if subjects.is_none() => {
                return Ok(None);
            }
            (Ok(team), Ok(audience)) => (team, audience),
            _ => return Err(ServerError::AccessConfiguration),
        };
        if audience.is_empty()
            || audience.len() > 256
            || !audience.bytes().all(|byte| byte.is_ascii_graphic())
        {
            return Err(ServerError::AccessConfiguration);
        }

        let issuer = team_issuer(&team).ok_or(ServerError::AccessConfiguration)?;
        let endpoint = Url::parse(&format!("{issuer}/cdn-cgi/access/certs"))
            .map_err(|_| ServerError::AccessConfiguration)?;
        let client = Client::builder()
            .https_only(true)
            .redirect(Policy::none())
            .timeout(FETCH_TIMEOUT)
            .build()
            .map_err(|_| ServerError::AccessConfiguration)?;
        Self::new(client, endpoint, &issuer, &audience, subjects)
            .await
            .map(Some)
    }

    async fn new(
        client: Client,
        endpoint: Url,
        issuer: &str,
        audience: &str,
        subjects: Option<HashSet<String>>,
    ) -> Result<Self, ServerError> {
        let mut validation = Validation::new(Algorithm::RS256);
        validation.set_issuer(&[issuer]);
        validation.set_audience(&[audience]);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);
        validation.validate_nbf = true;
        validation.leeway = 0;

        let keys = fetch(&client, &endpoint).await?;
        let now = Instant::now();
        Ok(Self {
            client,
            endpoint,
            validation,
            subjects,
            cache: Mutex::new(Cache {
                keys,
                expires: now + CACHE_TTL,
                next_refresh: now + REFRESH_INTERVAL,
            }),
        })
    }

    pub(crate) async fn verifies(&self, token: &str) -> bool {
        if token.len() > MAX_TOKEN_BYTES {
            return false;
        }
        let Ok(header) = decode_header(token) else {
            return false;
        };
        let Some(kid) = header.kid.filter(|kid| valid_kid(kid)) else {
            return false;
        };
        if header.alg != Algorithm::RS256 {
            return false;
        }
        let mut cache = self.cache.lock().await;
        let now = Instant::now();
        if now < cache.expires
            && let Some(key) = cache.keys.get(&kid)
        {
            return self.verifies_claims(token, key);
        }
        if now < cache.next_refresh {
            return false;
        }
        cache.next_refresh = now + REFRESH_INTERVAL;
        let Ok(keys) = fetch(&self.client, &self.endpoint).await else {
            return false;
        };
        cache.keys = keys;
        cache.expires = Instant::now() + CACHE_TTL;
        cache
            .keys
            .get(&kid)
            .is_some_and(|key| self.verifies_claims(token, key))
    }
    fn verifies_claims(&self, token: &str, key: &DecodingKey) -> bool {
        let Ok(decoded) = decode::<Claims>(token, key, &self.validation) else {
            return false;
        };
        let Some(subjects) = &self.subjects else {
            return true;
        };
        // Cloudflare service tokens use an empty sub and sign the client ID in common_name.
        // Never use a client-provided header, or fall back to a second identity claim.
        let claim = match decoded.claims.get("sub").and_then(|value| value.as_str()) {
            Some("") => decoded.claims.get("common_name"),
            Some(_) => decoded.claims.get("email"),
            None => return false,
        };
        claim
            .and_then(|value| value.as_str())
            .is_some_and(|value| subjects.contains(value))
    }
}

fn parse_subjects(raw: &str) -> Result<HashSet<String>, ServerError> {
    let mut subjects = HashSet::new();
    for subject in raw.split(',').map(str::trim) {
        if subject.is_empty()
            || subject.len() > 256
            || !subject.bytes().all(|byte| byte.is_ascii_graphic())
            || !(subject.contains('@') || subject.ends_with(".access"))
            || subjects.len() >= 128
        {
            return Err(ServerError::AccessConfiguration);
        }
        subjects.insert(subject.to_owned());
    }
    Ok(subjects)
}

fn team_issuer(team: &str) -> Option<String> {
    let alphanumeric = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit();
    let (first, last) = (team.bytes().next()?, team.bytes().next_back()?);
    (team.len() <= 63
        && alphanumeric(first)
        && alphanumeric(last)
        && team.bytes().all(|byte| alphanumeric(byte) || byte == b'-'))
    .then(|| format!("https://{team}.cloudflareaccess.com"))
}

fn valid_kid(kid: &str) -> bool {
    !kid.is_empty() && kid.len() <= 128 && kid.bytes().all(|byte| byte.is_ascii_graphic())
}

async fn fetch(
    client: &Client,
    endpoint: &Url,
) -> Result<HashMap<String, DecodingKey>, ServerError> {
    let mut response = client
        .get(endpoint.clone())
        .send()
        .await
        .map_err(|_| ServerError::AccessKeys)?;
    if !response.status().is_success()
        || response
            .content_length()
            .is_some_and(|len| len > MAX_JWKS_BYTES as u64)
    {
        return Err(ServerError::AccessKeys);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| ServerError::AccessKeys)?
    {
        if chunk.len() > MAX_JWKS_BYTES - bytes.len() {
            return Err(ServerError::AccessKeys);
        }
        bytes.extend_from_slice(&chunk);
    }
    parse_keys(&bytes)
}

fn parse_keys(bytes: &[u8]) -> Result<HashMap<String, DecodingKey>, ServerError> {
    let key_set: KeySet = serde_json::from_slice(bytes).map_err(|_| ServerError::AccessKeys)?;
    if key_set.keys.len() > MAX_KEYS {
        return Err(ServerError::AccessKeys);
    }
    let mut keys = HashMap::new();
    for jwk in key_set.keys {
        if jwk.kty != "RSA"
            || jwk.alg.as_deref().is_some_and(|alg| alg != "RS256")
            || jwk.usage.as_deref().is_some_and(|usage| usage != "sig")
        {
            continue;
        }
        let (Some(n), Some(e)) = (jwk.n, jwk.e) else {
            return Err(ServerError::AccessKeys);
        };
        if !valid_kid(&jwk.kid) || !valid_rsa_components(&n, &e) {
            return Err(ServerError::AccessKeys);
        }
        let key = DecodingKey::from_rsa_components(&n, &e).map_err(|_| ServerError::AccessKeys)?;
        if keys.insert(jwk.kid, key).is_some() {
            return Err(ServerError::AccessKeys);
        }
    }
    if keys.is_empty() {
        return Err(ServerError::AccessKeys);
    }
    Ok(keys)
}

fn valid_rsa_components(modulus: &str, exponent: &str) -> bool {
    if !(342..=1366).contains(&modulus.len()) || !(2..=6).contains(&exponent.len()) {
        return false;
    }
    let (Ok(modulus), Ok(exponent)) = (
        URL_SAFE_NO_PAD.decode(modulus),
        URL_SAFE_NO_PAD.decode(exponent),
    ) else {
        return false;
    };
    (256..=1024).contains(&modulus.len())
        && modulus.first().is_some_and(|byte| *byte >= 128)
        && modulus.last().is_some_and(|byte| byte & 1 == 1)
        && (1..=4).contains(&exponent.len())
        && exponent.first().is_some_and(|byte| *byte != 0)
        && exponent.last().is_some_and(|byte| byte & 1 == 1)
        && exponent != [1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn verifies_signed_access_claims_against_loopback_jwks() {
        use axum::{Json, Router, routing::get};
        use serde_json::Value;

        // The fixture contains only a public key and synthetic signatures.
        let fixture: Value =
            serde_json::from_str(include_str!("../tests/fixtures/access-jwt.json")).unwrap();
        let jwks = fixture["jwks"].clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/certs", listener.local_addr().unwrap());
        let app = Router::new().route("/certs", get(move || async { Json(jwks) }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let verifier = AccessVerifier::new(
            Client::builder()
                .no_proxy()
                .timeout(FETCH_TIMEOUT)
                .build()
                .unwrap(),
            Url::parse(&endpoint).unwrap(),
            "https://fixture-team.cloudflareaccess.com",
            "fixture-audience",
            None,
        )
        .await
        .unwrap();
        let tokens = &fixture["tokens"];
        assert!(verifier.verifies(tokens["valid"].as_str().unwrap()).await);
        for name in ["wrong_audience", "wrong_issuer", "expired", "unknown_key"] {
            assert!(
                !verifier.verifies(tokens[name].as_str().unwrap()).await,
                "{name}"
            );
        }
        server.abort();
    }

    #[tokio::test]
    async fn access_allowlist_uses_only_the_verified_identity_claim() {
        use axum::{Json, Router, routing::get};
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/access-subjects.json")).unwrap();
        let jwks = fixture["jwks"].clone();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/certs", listener.local_addr().unwrap());
        let app = Router::new().route("/certs", get(move || async { Json(jwks) }));
        let server = tokio::spawn(async move { axum::serve(listener, app).await });
        let verifier = AccessVerifier::new(
            Client::builder()
                .no_proxy()
                .timeout(FETCH_TIMEOUT)
                .build()
                .unwrap(),
            Url::parse(&endpoint).unwrap(),
            "https://fixture-team.cloudflareaccess.com",
            "fixture-audience",
            Some(parse_subjects("allowed@example.test,fixture-client.access").unwrap()),
        )
        .await
        .unwrap();
        for (name, accepted) in [
            ("allowed_email", true),
            ("other_email", false),
            ("allowed_service", true),
            ("other_service", false),
        ] {
            assert_eq!(
                verifier
                    .verifies(fixture["tokens"][name].as_str().unwrap())
                    .await,
                accepted,
                "{name}"
            );
        }
        server.abort();
    }

    #[test]
    fn issuer_uses_only_a_team_slug() {
        assert_eq!(
            team_issuer("fixture-team").unwrap(),
            "https://fixture-team.cloudflareaccess.com"
        );
        for invalid in ["", "-team", "team-", "team.example", "team/path", "a@b"] {
            assert!(team_issuer(invalid).is_none());
        }
    }

    #[test]
    fn rejects_empty_or_non_rs256_key_sets() {
        for jwks in [
            r#"{"keys":[]}"#,
            r#"{"keys":[{"kid":"wrong","kty":"oct","alg":"HS256"}]}"#,
            r#"{"keys":[{"kid":"wrong","kty":"RSA","alg":"RS256","n":"AQ","e":"AQ"}]}"#,
        ] {
            assert!(parse_keys(jwks.as_bytes()).is_err());
        }
    }
}

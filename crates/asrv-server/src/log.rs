//! Content-free structured logs: one JSON object per line on stderr.
//!
//! Field values are static strings, integers or booleans only, so prompts, note text,
//! tokens, keys and upstream messages cannot reach a log line.

use std::io::Write;

use asrv_providers::ProviderError;
use serde_json::{Map, Value as Json};

#[derive(Clone, Copy, Debug)]
pub(crate) enum Level {
    Info,
    Warn,
    Error,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Value {
    Str(&'static str),
    Int(i64),
    Bool(bool),
}

impl From<&'static str> for Value {
    fn from(value: &'static str) -> Self {
        Self::Str(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Self::Int(i64::from(value))
    }
}

impl From<u16> for Value {
    fn from(value: u16) -> Self {
        Self::Int(i64::from(value))
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Self::Bool(value)
    }
}

pub(crate) fn emit(level: Level, event: &'static str, fields: &[(&'static str, Value)]) {
    let line = render(level, event, fields);
    #[cfg(test)]
    if capture::push(&line) {
        return;
    }
    let _ = writeln!(std::io::stderr().lock(), "{line}");
}

fn render(level: Level, event: &'static str, fields: &[(&'static str, Value)]) -> String {
    let mut object = Map::new();
    object.insert(
        "ts".into(),
        crate::unix_seconds().unwrap_or_default().into(),
    );
    object.insert(
        "level".into(),
        match level {
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        }
        .into(),
    );
    object.insert("event".into(), event.into());
    for (name, value) in fields {
        let value: Json = match value {
            Value::Str(value) => (*value).into(),
            Value::Int(value) => (*value).into(),
            Value::Bool(value) => (*value).into(),
        };
        object.insert((*name).into(), value);
    }
    Json::Object(object).to_string()
}

/// Job kinds are logged by name only when they are known, never as stored text.
pub(crate) fn job_kind(kind: &str) -> &'static str {
    match kind {
        asrv_storage::EMBED_BATCH => asrv_storage::EMBED_BATCH,
        asrv_storage::VMEM_ENRICH => asrv_storage::VMEM_ENRICH,
        asrv_storage::AMEM_HYGIENE => asrv_storage::AMEM_HYGIENE,
        asrv_storage::DISTILL_SESSION => asrv_storage::DISTILL_SESSION,
        asrv_storage::SKILL_MINER => asrv_storage::SKILL_MINER,
        _ => "unknown",
    }
}

/// A provider error as its variant, upstream HTTP status and static configuration detail.
pub(crate) fn provider_error(
    error: &ProviderError,
) -> (&'static str, Option<u16>, Option<&'static str>) {
    match error {
        ProviderError::Config(detail) => ("config", None, Some(detail)),
        ProviderError::InputRejected(status) => ("input_rejected", Some(status.as_u16()), None),
        ProviderError::Client(status) => ("client", Some(status.as_u16()), None),
        ProviderError::Credential => ("credential", None, None),
        ProviderError::Request => ("request", None, None),
        ProviderError::RetryableStatus(status) => ("retryable_status", Some(status.as_u16()), None),
        ProviderError::Upstream(status) => ("upstream", Some(status.as_u16()), None),
        ProviderError::Response => ("response", None, None),
        ProviderError::ModelMismatch => ("model_mismatch", None, None),
        ProviderError::InvalidInput => ("invalid_input", None, None),
        ProviderError::UsageLog => ("usage_log", None, None),
    }
}

/// Fields describing a provider error, for `provider.error` and configuration events.
pub(crate) fn provider_fields(error: &ProviderError) -> Vec<(&'static str, Value)> {
    let (variant, status, detail) = provider_error(error);
    let mut fields = vec![("providerError", Value::Str(variant))];
    if let Some(status) = status {
        fields.push(("httpStatus", status.into()));
    }
    if let Some(detail) = detail {
        fields.push(("detail", Value::Str(detail)));
    }
    fields
}

/// Carries test log capture into a spawned task; a no-op outside tests.
#[cfg(not(test))]
pub(crate) fn inherit<F: std::future::Future>(future: F) -> F {
    future
}

#[cfg(test)]
pub(crate) use capture::inherit;

#[cfg(test)]
pub(crate) mod capture {
    use std::sync::{Arc, Mutex};

    type Lines = Arc<Mutex<Vec<String>>>;

    tokio::task_local! {
        static LINES: Lines;
    }

    pub(super) fn push(line: &str) -> bool {
        LINES
            .try_with(|lines| lines.lock().unwrap().push(line.to_owned()))
            .is_ok()
    }

    pub(crate) fn inherit<F>(
        future: F,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = F::Output> + Send>>
    where
        F: std::future::Future + Send + 'static,
    {
        match LINES.try_with(Arc::clone) {
            Ok(lines) => Box::pin(LINES.scope(lines, future)),
            Err(_) => Box::pin(future),
        }
    }

    /// Runs `future` and returns the log lines it and the tasks it spawned through
    /// `inherit` emitted.
    pub(crate) async fn lines<F: std::future::Future>(future: F) -> (F::Output, Vec<String>) {
        let lines = Lines::default();
        let output = LINES.scope(Arc::clone(&lines), future).await;
        let lines = std::mem::take(&mut *lines.lock().unwrap());
        (output, lines)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_one_json_object_with_static_fields() {
        let line = render(
            Level::Warn,
            "job.failed",
            &[
                ("kind", job_kind("free text that is not a kind").into()),
                ("jobId", 7_i64.into()),
                ("terminal", true.into()),
            ],
        );
        let value: Json = serde_json::from_str(&line).unwrap();
        assert_eq!(value["level"], "warn");
        assert_eq!(value["event"], "job.failed");
        assert_eq!(value["kind"], "unknown");
        assert_eq!(value["jobId"], 7);
        assert_eq!(value["terminal"], true);
        assert!(!line.contains('\n'));
    }
}

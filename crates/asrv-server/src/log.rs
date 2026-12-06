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

#[cfg(test)]
pub(crate) mod capture {
    use std::cell::RefCell;

    tokio::task_local! {
        static LINES: RefCell<Vec<String>>;
    }

    pub(super) fn push(line: &str) -> bool {
        LINES
            .try_with(|lines| lines.borrow_mut().push(line.to_owned()))
            .is_ok()
    }

    /// Runs `future` and returns the log lines it emitted on its own task.
    pub(crate) async fn lines<F: std::future::Future>(future: F) -> (F::Output, Vec<String>) {
        LINES
            .scope(RefCell::new(Vec::new()), async {
                let output = future.await;
                let lines = LINES.with(|lines| lines.take());
                (output, lines)
            })
            .await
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

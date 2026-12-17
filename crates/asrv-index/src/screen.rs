use std::{error::Error, fmt, sync::LazyLock};

use icu_normalizer::ComposingNormalizer;
use icu_properties::{CodePointSetData, props::DefaultIgnorableCodePoint};
use regex::{Regex, RegexSet};

// ECMAScript includes the literal BOM (U+FEFF) and excludes NEL (U+0085).
const ECMASCRIPT_WHITESPACE: &str = r"\t\n\v\f\r\p{Zs}\p{Zl}\p{Zp}﻿";

static EMAIL_DELIMITERS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(r#"[{ECMASCRIPT_WHITESPACE}<>()\[\]{{}}",;:]+"#))
        .expect("built-in email delimiters are valid")
});

static PATH_DELIMITERS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(&format!(r#"[{ECMASCRIPT_WHITESPACE}"'`(){{}}\[\],;:=<>]+"#))
        .expect("built-in path delimiters are valid")
});

static SECRETS: LazyLock<RegexSet> = LazyLock::new(|| {
    let keyword = format!(
        r"(?-u:\b)(?i-u:password|passwd|secret|api[_-]?key|token)[{ECMASCRIPT_WHITESPACE}]*[:=][{ECMASCRIPT_WHITESPACE}]*[^{ECMASCRIPT_WHITESPACE}]{{8,}}"
    );
    RegexSet::new([
        r"-----BEGIN [A-Z ]*PRIVATE KEY-----",
        r"(?-u:\b)AKIA[0-9A-Z]{16}(?-u:\b)",
        r"(?-u:\b)gh[pousr]_[A-Za-z0-9]{30,}",
        r"(?-u:\b)github_pat_[A-Za-z0-9_]{40,}",
        r"(?-u:\b)sk-[A-Za-z0-9_-]{20,}",
        r"(?-u:\b)xox[abprs]-[A-Za-z0-9-]{10,}",
        r"(?-u:\b)AIza[0-9A-Za-z_-]{35}(?-u:\b)",
        r"(?-u:\b)eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}",
        &keyword,
    ])
    .expect("built-in secret expressions are valid")
});

const DENY_SEGMENTS: &[&str] = &[
    ".maru/secrets",
    ".agenthub/state",
    ".agenthub/archive",
    ".agenthub/suite/secrets",
];
static DENY_NAMES: LazyLock<RegexSet> = LazyLock::new(|| {
    RegexSet::new([
        r"^\.env",
        r"\.pem$",
        r"\.key$",
        r"^id_rsa",
        r"^id_ed25519",
        r"^credentials(\.|$)",
        r"^auth\.json$",
        r"^\.netrc$",
        r"^\.npmrc$",
        r"^\.pypirc$",
    ])
    .expect("built-in deny expressions are valid")
});

static PII_NUMBER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?-u:\b(?:\d{6}-\d{7}|\d{3}-\d{2}-\d{4})\b)")
        .expect("built-in number expression is valid")
});
static PII_EMAIL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i-u:[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,})")
        .expect("built-in email expression is valid")
});
static PATH_CANDIDATE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"/?[\p{L}\p{M}\p{N}_.~\-]+(?:/[\p{L}\p{M}\p{N}_.~\-]+)+|[\p{L}\p{M}\p{N}_\-]+\.\p{L}[\p{L}\p{M}\p{N}_]{0,9}")
        .expect("built-in path expression is valid")
});

#[derive(Clone, Default, PartialEq, Eq)]
pub struct ScreenPolicy {
    normalized_deny_paths: Vec<String>,
    pii_patterns: Vec<String>,
}

#[derive(Debug)]
pub struct ScreenPolicyError;

impl fmt::Display for ScreenPolicyError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("screening policy requires at most 64 literals per list, each 1-256 bytes, nonblank after normalization, with no control characters")
    }
}

impl Error for ScreenPolicyError {}

impl ScreenPolicy {
    /// Configured patterns are literals, with folded matching in text and paths.
    pub fn new(deny_paths: &[&str], pii_patterns: &[&str]) -> Result<Self, ScreenPolicyError> {
        let normalized_deny_paths = normalize_literals(deny_paths)?
            .iter()
            .map(|path| normalize_path(path))
            .collect();
        Ok(Self {
            normalized_deny_paths,
            pii_patterns: normalize_literals(pii_patterns)?,
        })
    }
}

fn normalize_literals(literals: &[&str]) -> Result<Vec<String>, ScreenPolicyError> {
    if literals.len() > 64 {
        return Err(ScreenPolicyError);
    }
    literals
        .iter()
        .map(|literal| {
            if literal.is_empty()
                || literal.len() > 256
                || literal.bytes().any(|byte| byte.is_ascii_control())
            {
                return Err(ScreenPolicyError);
            }
            let normalized = fold(literal);
            if normalized.trim().is_empty() {
                return Err(ScreenPolicyError);
            }
            Ok(normalized)
        })
        .collect()
}

pub struct ScreenItem<'a> {
    /// All caller-supplied text fields intended for storage or transfer.
    pub text: &'a [&'a str],
    /// Explicit path fields screened for PII and denied paths after folding.
    pub paths: &'a [&'a str],
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DropCounts {
    pub secret: usize,
    pub deny_path: usize,
    pub pii: usize,
}

pub enum ScreenOutcome<'a> {
    Accepted(ScreenItem<'a>),
    Dropped(DropCounts),
}

/// Pass through a screened item, or drop it with a single payload-free verdict.
/// The policy does not retain input text or cache matches.
pub fn screen_item<'a>(item: ScreenItem<'a>, policy: &ScreenPolicy) -> ScreenOutcome<'a> {
    let fields = || item.text.iter().chain(item.paths);
    if fields().any(|field| looks_secret(field)) {
        return ScreenOutcome::Dropped(DropCounts {
            secret: 1,
            ..Default::default()
        });
    }
    for (field, explicit_path) in item
        .paths
        .iter()
        .map(|field| (field, true))
        .chain(item.text.iter().map(|field| (field, false)))
    {
        let folded = fold(field);
        if personal_data(&folded, &policy.pii_patterns) {
            return ScreenOutcome::Dropped(DropCounts {
                pii: 1,
                ..Default::default()
            });
        }
        let denied = if explicit_path {
            is_denied_path(&normalize_path(&folded), &policy.normalized_deny_paths)
        } else {
            mentions_denied_path(&folded, &policy.normalized_deny_paths)
        };
        if denied {
            return ScreenOutcome::Dropped(DropCounts {
                deny_path: 1,
                ..Default::default()
            });
        }
    }
    ScreenOutcome::Accepted(item)
}

/// Allow an attribution identifier if it contains no secret, PII, or configured deny literal.
pub fn screen_identifier(identifier: &str, policy: &ScreenPolicy) -> bool {
    if looks_secret(identifier) {
        return false;
    }
    let folded = fold(identifier);
    !personal_data(&folded, &policy.pii_patterns)
        && !contains_denied_literal(&folded, &policy.normalized_deny_paths)
        && !contains_denied_literal(&normalize_path(&folded), &policy.normalized_deny_paths)
}

/// Detect PII in any field independently of the single screening drop verdict.
pub fn contains_pii(item: &ScreenItem<'_>, policy: &ScreenPolicy) -> bool {
    item.text
        .iter()
        .chain(item.paths)
        .any(|field| personal_data(&fold(field), &policy.pii_patterns))
}

fn looks_secret(text: &str) -> bool {
    SECRETS.is_match(text)
        || (text.contains(['"', '\'']) && SECRETS.is_match(&text.replace(['"', '\''], "")))
}

fn fold(text: &str) -> String {
    let normalizer = ComposingNormalizer::new_nfkc();
    let ignorables = CodePointSetData::new::<DefaultIgnorableCodePoint>();
    let stripped: String = normalizer
        .normalize(text)
        .chars()
        .filter(|&character| !ignorables.contains(character))
        .collect();
    stripped.to_lowercase().replace('\\', "/")
}

fn personal_data(text: &str, literals: &[String]) -> bool {
    PII_NUMBER.is_match(text)
        || literals.iter().any(|pattern| text.contains(pattern))
        || (text.contains('@')
            && EMAIL_DELIMITERS
                .split(text)
                .filter(|token| token.contains('@'))
                .any(|token| {
                    token.encode_utf16().take(321).count() > 320 || PII_EMAIL.is_match(token)
                }))
}

fn is_denied_path(path: &str, extra: &[String]) -> bool {
    let wrapped = format!("/{path}/");
    DENY_SEGMENTS
        .iter()
        .any(|segment| wrapped.contains(&format!("/{segment}/")))
        || path
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .is_some_and(|name| DENY_NAMES.is_match(name))
        || contains_denied_literal(path, extra)
}

fn contains_denied_literal(path: &str, extra: &[String]) -> bool {
    extra
        .iter()
        .any(|entry| !entry.is_empty() && path.contains(entry))
}

fn normalize_path(path: &str) -> String {
    let mut parts = Vec::new();
    let absolute = path.starts_with('/');
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." if parts.last().is_some_and(|last| *last != "..") => {
                parts.pop();
            }
            ".." if absolute => {}
            _ => parts.push(part),
        }
    }
    let mut normalized = if absolute {
        String::from("/")
    } else {
        String::new()
    };
    normalized.push_str(&parts.join("/"));
    if normalized.is_empty() {
        normalized.push('.');
    }
    if path.ends_with('/') && !normalized.ends_with('/') {
        normalized.push('/');
    }
    normalized
}

fn mentions_denied_path(text: &str, extra: &[String]) -> bool {
    let canonical = ComposingNormalizer::new_nfc().normalize(text);
    let node_path = text.strip_prefix("path:").or_else(|| {
        text.strip_prefix("symbol:")
            .and_then(|value| value.rsplit_once('@').map(|(_, path)| path))
    });
    std::iter::once(text)
        .chain(node_path)
        .chain(
            PATH_CANDIDATE
                .find_iter(&canonical)
                .map(|candidate| candidate.as_str()),
        )
        .chain(PATH_DELIMITERS.split(text))
        .any(|path| !path.is_empty() && is_denied_path(&normalize_path(path), extra))
}

#[cfg(test)]
mod tests {
    use super::is_denied_path;

    #[derive(serde::Deserialize)]
    struct DenyCase {
        path: String,
        extra: Vec<String>,
        denied: bool,
    }

    #[test]
    fn suite_secrets_deny_segment_matches_directory_boundary() {
        assert!(is_denied_path(
            "repo/nested/.agenthub/suite/secrets/fixture.txt",
            &[],
        ));
        assert!(!is_denied_path(
            "repo/nested/.agenthub/suite/secrets-old/fixture.txt",
            &[],
        ));
    }

    #[test]
    fn upstream_deny_fixtures_match_the_raw_platform_predicate() {
        // Upstream generated these outcomes with isDenied, before the
        // standalone policy folds field values and validates configured extras.
        let cases: Vec<DenyCase> = serde_json::from_str(include_str!(
            "../tests/fixtures/screening-v1/deny-paths.json"
        ))
        .unwrap();
        assert_eq!(cases.len(), 35);
        for (index, case) in cases.iter().enumerate() {
            assert_eq!(
                is_denied_path(&case.path, &case.extra),
                case.denied,
                "deny-paths.json fixture #{}",
                index + 1
            );
        }
    }
}

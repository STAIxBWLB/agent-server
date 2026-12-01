use asrv_index::{DropCounts, ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use serde::Deserialize;
use sha2::{Digest, Sha256};

const MANIFEST: &[u8] = include_bytes!("fixtures/screening-v1/manifest.json");
const MANIFEST_SHA: &str = "849a9a4bde667ff0311f0ac55c0d969b39b23e843bfae7842742d304c26f170c";
const FIXTURES: [(&str, &[u8]); 3] = [
    (
        "secrets.json",
        include_bytes!("fixtures/screening-v1/secrets.json"),
    ),
    (
        "deny-paths.json",
        include_bytes!("fixtures/screening-v1/deny-paths.json"),
    ),
    ("pii.json", include_bytes!("fixtures/screening-v1/pii.json")),
];

#[derive(Deserialize)]
struct Manifest {
    version: u32,
    files: Vec<ManifestEntry>,
}

#[derive(Deserialize)]
struct ManifestEntry {
    path: String,
    sha256: String,
}

#[derive(Deserialize)]
struct SecretCase {
    text: String,
    secret: bool,
}

#[derive(Deserialize)]
struct DenyCase {
    path: String,
    extra: Vec<String>,
    denied: bool,
}

#[derive(Deserialize)]
struct PiiCase {
    text: String,
    patterns: Vec<String>,
    #[serde(rename = "match")]
    matched: bool,
}

fn check(outcome: ScreenOutcome<'_>, expected: DropCounts, file: &str, index: usize) {
    match outcome {
        ScreenOutcome::Accepted(_) => {
            assert_eq!(expected, DropCounts::default(), "{file} fixture #{index}")
        }
        ScreenOutcome::Dropped(actual) => assert_eq!(actual, expected, "{file} fixture #{index}"),
    }
}

#[test]
fn published_screening_v1_manifest_and_every_case_match() {
    assert_eq!(format!("{:x}", Sha256::digest(MANIFEST)), MANIFEST_SHA);
    let manifest: Manifest = serde_json::from_slice(MANIFEST).unwrap();
    assert_eq!(manifest.version, 1);
    assert_eq!(manifest.files.len(), FIXTURES.len());
    for ((path, data), entry) in FIXTURES.iter().zip(manifest.files) {
        assert_eq!(*path, entry.path);
        assert_eq!(
            format!("{:x}", Sha256::digest(data)),
            entry.sha256,
            "{path}"
        );
    }

    let [(_, secrets), (_, deny_paths), (_, pii)] = FIXTURES;
    let policy = ScreenPolicy::default();
    let cases: Vec<SecretCase> = serde_json::from_slice(secrets).unwrap();
    assert_eq!(cases.len(), 18);
    for (index, case) in cases.iter().enumerate() {
        check(
            screen_item(
                ScreenItem {
                    text: &[&case.text],
                    paths: &[],
                },
                &policy,
            ),
            DropCounts {
                secret: usize::from(case.secret),
                ..Default::default()
            },
            "secrets.json",
            index + 1,
        );
    }
    let cases: Vec<DenyCase> = serde_json::from_slice(deny_paths).unwrap();
    assert_eq!(cases.len(), 33);
    for (index, case) in cases.iter().enumerate() {
        // The upstream primitive ignores empty extras. A configured policy rejects them.
        let extra: Vec<_> = case
            .extra
            .iter()
            .map(String::as_str)
            .filter(|value| !value.is_empty())
            .collect();
        let policy = ScreenPolicy::new(&extra, &[]).unwrap();
        check(
            screen_item(
                ScreenItem {
                    text: &[],
                    paths: &[&case.path],
                },
                &policy,
            ),
            DropCounts {
                deny_path: usize::from(case.denied),
                ..Default::default()
            },
            "deny-paths.json",
            index + 1,
        );
    }
    let cases: Vec<PiiCase> = serde_json::from_slice(pii).unwrap();
    assert_eq!(cases.len(), 10);
    for (index, case) in cases.iter().enumerate() {
        let patterns: Vec<_> = case.patterns.iter().map(String::as_str).collect();
        let policy = ScreenPolicy::new(&[], &patterns).unwrap();
        check(
            screen_item(
                ScreenItem {
                    text: &[&case.text],
                    paths: &[],
                },
                &policy,
            ),
            DropCounts {
                pii: usize::from(case.matched),
                ..Default::default()
            },
            "pii.json",
            index + 1,
        );
    }
}

#[test]
fn screens_free_text_paths_and_returns_clean_input_unchanged() {
    let policy = ScreenPolicy::default();
    check(
        screen_item(
            ScreenItem {
                text: &["See path:repo/nested/EXAMPLE.PEM"],
                paths: &[],
            },
            &policy,
        ),
        DropCounts {
            deny_path: 1,
            ..Default::default()
        },
        "free-text path",
        1,
    );
    let clean = ["Keep this text unchanged."];
    match screen_item(
        ScreenItem {
            text: &clean,
            paths: &[],
        },
        &policy,
    ) {
        ScreenOutcome::Accepted(item) => assert_eq!(item.text, clean),
        ScreenOutcome::Dropped(_) => panic!("clean input was unexpectedly rejected"),
    }
}

#[test]
fn policy_rejects_invalid_literals_without_echoing_them() {
    let oversized = "x".repeat(257);
    for literals in [
        &[""][..],
        &[" "][..],
        &["line\nbreak"][..],
        &[oversized.as_str()][..],
        &["x"; 65][..],
    ] {
        for result in [
            ScreenPolicy::new(literals, &[]),
            ScreenPolicy::new(&[], literals),
        ] {
            let Err(error) = result else {
                panic!("invalid policy was accepted")
            };
            let message = error.to_string();
            assert!(message.contains("64"));
            assert!(message.contains("1-256 bytes"));
            assert!(message.contains("no control characters"));
        }
    }
}

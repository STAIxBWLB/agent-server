use asrv_index::{DropCounts, ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use serde::Deserialize;
use sha2::{Digest, Sha256};

const MANIFEST: &[u8] = include_bytes!("fixtures/screening-v1/manifest.json");
const MANIFEST_SHA: &str = "68c3effe3182f8872c169c32f356275fc6a5248d15f418a4c18e826a1439ca47";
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
fn published_screening_v1_manifest_secret_and_pii_cases_match() {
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

    let [(_, secrets), _, (_, pii)] = FIXTURES;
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
fn published_deny_paths_match_public_policy_expectations() {
    use PublicDenyVerdict::{Accept, Deny, DenyAfterFolding, InvalidPolicy};

    #[derive(Clone, Copy, Debug)]
    enum PublicDenyVerdict {
        Accept,
        Deny,
        DenyAfterFolding,
        InvalidPolicy,
    }

    let cases: Vec<DenyCase> = serde_json::from_slice(FIXTURES[1].1).unwrap();
    // One entry per upstream case, in published order.
    let expected = [
        Deny,             // 1
        Accept,           // 2
        Deny,             // 3
        Accept,           // 4
        Deny,             // 5
        Accept,           // 6
        Deny,             // 7
        Accept,           // 8
        Deny,             // 9
        Accept,           // 10
        Deny,             // 11
        Accept,           // 12
        Deny,             // 13
        Accept,           // 14
        Deny,             // 15
        Accept,           // 16
        Deny,             // 17
        Accept,           // 18
        Deny,             // 19
        Accept,           // 20
        Deny,             // 21
        Accept,           // 22
        Deny,             // 23
        Accept,           // 24
        Deny,             // 25
        Accept,           // 26
        Deny,             // 27
        Accept,           // 28
        Deny,             // 29
        DenyAfterFolding, // 30
        InvalidPolicy,    // 31
        Accept,           // 32
        DenyAfterFolding, // 33
        DenyAfterFolding, // 34
        DenyAfterFolding, // 35
    ];
    assert_eq!(cases.len(), 35);
    assert_eq!(cases.len(), expected.len());
    for (offset, (case, verdict)) in cases.iter().zip(expected).enumerate() {
        let index = offset + 1;
        assert_eq!(
            case.denied,
            matches!(verdict, Deny),
            "deny-paths.json fixture #{index}"
        );
        let extra: Vec<_> = case.extra.iter().map(String::as_str).collect();
        let policy = ScreenPolicy::new(&extra, &[]);
        if matches!(verdict, InvalidPolicy) {
            assert!(policy.is_err(), "deny-paths.json fixture #{index}");
            continue;
        }
        check(
            screen_item(
                ScreenItem {
                    text: &[],
                    paths: &[&case.path],
                },
                &policy.unwrap(),
            ),
            DropCounts {
                deny_path: usize::from(matches!(verdict, Deny | DenyAfterFolding)),
                ..Default::default()
            },
            "deny-paths.json",
            index,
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

#[test]
fn explicit_paths_are_screened_after_folding_and_normalization() {
    let policy = ScreenPolicy::new(&[], &["restricted-marker"]).unwrap();
    for (index, (path, expected)) in [
        (
            r"repo\.env",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
        (
            r"repo\.agenthub\state\fixture.txt",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
        (
            "repo/.maru/foo/../secrets/fixture.txt",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
        (
            "repo/.maru/./secrets/fixture.txt",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
        (
            "repo/.maru//secrets/fixture.txt",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
        (
            "repo/.ENV",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
        (
            "repo/123456-1234567.txt",
            DropCounts {
                pii: 1,
                ..Default::default()
            },
        ),
        (
            "notes/person@example.invalid.md",
            DropCounts {
                pii: 1,
                ..Default::default()
            },
        ),
        (
            "notes/RESTRICTED-MARKER.md",
            DropCounts {
                pii: 1,
                ..Default::default()
            },
        ),
        ("notes/ordinary.md", DropCounts::default()),
    ]
    .into_iter()
    .enumerate()
    {
        check(
            screen_item(
                ScreenItem {
                    text: &[],
                    paths: &[path],
                },
                &policy,
            ),
            expected,
            "explicit path",
            index + 1,
        );
    }
}

#[test]
fn screening_matches_ecmascript_whitespace_boundaries() {
    let policy = ScreenPolicy::default();
    let email = format!("{}@", "x".repeat(321));
    for (index, (text, expected)) in [
        (
            "TOKEN﻿=﻿example8",
            DropCounts {
                secret: 1,
                ..Default::default()
            },
        ),
        (
            email.as_str(),
            DropCounts {
                pii: 1,
                ..Default::default()
            },
        ),
        (".npmrcsuffix", DropCounts::default()),
        (
            ".npmrc suffix",
            DropCounts {
                deny_path: 1,
                ..Default::default()
            },
        ),
    ]
    .into_iter()
    .enumerate()
    {
        check(
            screen_item(
                ScreenItem {
                    text: &[text],
                    paths: &[],
                },
                &policy,
            ),
            expected,
            "ECMAScript whitespace",
            index + 1,
        );
    }
}

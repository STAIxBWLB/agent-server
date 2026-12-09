#![cfg(unix)]

use std::{
    fs,
    io::ErrorKind,
    net::TcpListener,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{Command, Output},
};

const FIXTURE: &str = include_str!("fixtures/agent-mem-v0.52.0-capture.jsonl");

fn run(root: &Path, endpoint: &str, extra: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_asrv"))
        .env_clear()
        .env("PATH", root)
        .env("ASRV_HOME", root)
        .args(["push", "--amem-home"])
        .arg(root)
        .args([
            "--amem-project",
            "example.test/team/repo",
            "--capture-session",
            "1234567890abcdef",
            "--endpoint",
            endpoint,
            "--json",
        ])
        .args(extra)
        .output()
        .unwrap()
}

fn rewrite_first_row(export: &Path, edit: impl FnOnce(&mut serde_json::Value)) {
    let mut lines = FIXTURE.lines();
    let mut row: serde_json::Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    edit(&mut row);
    let mut authored = row.as_object().unwrap().clone();
    for key in ["schema", "type", "rowId", "contentHash"] {
        authored.remove(key);
    }
    row["contentHash"] = asrv_server::ingest::amem_hash(&authored, true).into();
    fs::write(
        export,
        format!("{row}\n{}\n", lines.collect::<Vec<_>>().join("\n")),
    )
    .unwrap();
}

#[test]
fn complete_capture_fixture_passes_and_incomplete_or_opted_out_sends_nothing() {
    let root = tempfile::tempdir().unwrap();
    let amem = root.path().join("amem");
    fs::write(
        &amem,
        r#"#!/bin/sh
case "$*" in
    --version) /bin/echo 'amem 0.52.0'; exit 0 ;;
    'capture export example.test/team/repo --session 1234567890abcdef --format jsonl --read-only')
        [ -f "$AMEM_HOME/export" ] || exit 1
        /bin/cat "$AMEM_HOME/export"
        ;;
    *) exit 9 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(amem, fs::Permissions::from_mode(0o700)).unwrap();
    let endpoint = TcpListener::bind("127.0.0.1:0").unwrap();
    endpoint.set_nonblocking(true).unwrap();
    let url = format!("http://{}", endpoint.local_addr().unwrap());
    assert!(!run(root.path(), &url, &[]).status.success());
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    let mixed = run(
        root.path(),
        &url,
        &[
            "--arev",
            "--arev-project",
            "github.com/example/demo",
            "--machine-id",
            "test-machine",
        ],
    );
    assert!(!mixed.status.success());
    let error = String::from_utf8_lossy(&mixed.stderr);
    assert!(
        error.contains("--arev") && error.contains("--capture-session"),
        "{error}"
    );
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    let export = root.path().join("export");
    fs::write(&export, FIXTURE.lines().next().unwrap()).unwrap();
    assert!(!run(root.path(), &url, &[]).status.success());
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    fs::write(&export, FIXTURE).unwrap();
    let output = run(root.path(), &url, &["--dry-run"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let receipt: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(receipt["candidates"], 2);
    assert_eq!(receipt["uploaded"], 0);
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);

    let policy = root.path().join("policy.json");
    fs::write(&policy, r#"{"piiPatterns":["local fixture contract"]}"#).unwrap();
    let policy_ref = policy.to_str().unwrap();
    let refused = run(root.path(), &url, &["--policy-file", policy_ref]);
    assert!(!refused.status.success());
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(error.contains("session contains PII rows"), "{error}");
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);

    for paths in [
        serde_json::json!([format!("sk-{}", "x".repeat(24))]),
        serde_json::json!(["denied-path/notes.txt"]),
    ] {
        rewrite_first_row(&export, |row| row["paths"] = paths);
        fs::write(
            &policy,
            r#"{"denyPaths":["denied-path"],"piiPatterns":["local fixture contract"]}"#,
        )
        .unwrap();
        let refused = run(root.path(), &url, &["--policy-file", policy_ref]);
        assert!(!refused.status.success());
        let error = String::from_utf8_lossy(&refused.stderr);
        assert!(error.contains("session contains PII rows"), "{error}");
        assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }

    let invalid_machine = run(root.path(), &url, &["--machine-id", "../bad"]);
    let missing_policy = run(root.path(), &url, &["--policy-file", "missing.json"]);
    fs::write(&policy, "{").unwrap();
    let invalid_policy = run(root.path(), &url, &["--policy-file", policy_ref]);
    for (output, flag) in [
        (invalid_machine, "--machine-id"),
        (missing_policy, "--policy-file"),
        (invalid_policy, "--policy-file"),
    ] {
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("could not push") && error.contains(flag),
            "{error}"
        );
        assert!(!error.contains("--vmem-vault"), "{error}");
    }
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);

    rewrite_first_row(&export, |row| row["privacyTier"] = serde_json::json!("pii"));
    let refused = run(root.path(), &url, &[]);
    assert!(!refused.status.success());
    let error = String::from_utf8_lossy(&refused.stderr);
    assert!(error.contains("session contains PII rows"), "{error}");
    assert!(error.contains("Keep this session local"), "{error}");
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

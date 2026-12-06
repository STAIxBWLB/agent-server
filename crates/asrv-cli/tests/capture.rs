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
    let export = root.path().join("export");
    fs::write(&export, FIXTURE.lines().next().unwrap()).unwrap();
    assert!(!run(root.path(), &url, &[]).status.success());
    assert_eq!(endpoint.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    fs::write(export, FIXTURE).unwrap();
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
}

use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

use asrv_storage::{MachineMeta, SqliteStorageBackend, StorageBackend};
use serde_json::Value;
use tempfile::tempdir;

fn run(data_dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_asrv"))
        .env_clear()
        .env("ASRV_HOME", data_dir)
        .args(args)
        .output()
        .expect("run asrv")
}

#[test]
fn non_loopback_without_auth_fails_with_token_creation_hint() {
    let dir = tempdir().unwrap();
    let output = run(dir.path(), &["serve", "--host", "0.0.0.0", "--port", "0"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("asrv token create"), "{stderr}");
    assert!(!dir.path().join("server.db").exists());
}

#[test]
fn supplied_token_file_without_principal_explains_initialization() {
    let dir = tempdir().unwrap();
    let output = run(
        dir.path(),
        &["serve", "--token-file", "owner.token", "--port", "0"],
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("no bearer principal"), "{stderr}");
    assert!(
        stderr.contains("asrv token create --data-dir DIR --out FILE"),
        "{stderr}"
    );
    assert!(!dir.path().join("server.db").exists());
}

#[test]
fn token_create_keeps_the_raw_credential_in_the_requested_file() {
    let dir = tempdir().unwrap();
    let token_file = dir.path().join("owner.token");
    let out = token_file.to_str().unwrap();
    let refused = run(dir.path(), &["token", "create", "--json"]);
    assert!(!refused.status.success());
    assert!(!dir.path().join("auth/principal.json").exists());

    let output = run(dir.path(), &["token", "create", "--out", out, "--json"]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(report["keyId"].is_string());
    assert!(report.get("token").is_none());
    let principal_file = dir.path().join("auth/principal.json");
    let principal_text = fs::read_to_string(&principal_file).unwrap();
    let principal: Value = serde_json::from_str(&principal_text).unwrap();
    let token = fs::read_to_string(&token_file).unwrap();
    assert_eq!(principal["keyId"], report["keyId"]);
    assert_eq!(principal["sha256"].as_str().unwrap().len(), 64);
    assert!(!principal_text.contains(token.trim()));

    #[cfg(unix)]
    for file in [&token_file, &principal_file] {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn backup_captures_committed_rows_while_source_is_open() {
    let dir = tempdir().unwrap();
    let source = SqliteStorageBackend::open(dir.path()).unwrap();
    source
        .upsert_machine(MachineMeta {
            machine_id: "fixture-machine",
            last_seen_at: 1,
        })
        .unwrap();

    let snapshot_dir = tempdir().unwrap();
    let snapshot_file = snapshot_dir.path().join("server.db");
    let out = snapshot_file.to_str().unwrap();
    let output = run(dir.path(), &["backup", "--out", out]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let snapshot = SqliteStorageBackend::open(snapshot_dir.path()).unwrap();
    assert_eq!(snapshot.stats().unwrap().machine_count, 1);
}

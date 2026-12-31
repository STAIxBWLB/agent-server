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
fn digest_command_requests_default_window_and_renders_report_or_json() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        time::Duration,
    };

    let data = tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        let body = r#"{"generatedAt":"2026-12-12T00:00:00Z","window":"7d","since":"2026-12-05T00:00:00Z","groups":[{"id":"group-hash","scopes":["project:fixture"],"projects":["fixture"],"throughput":{"completed":4,"knownCompleted":4,"cancelled":1,"knownCancelled":1,"byClass":[{"class":"implement","completed":4,"cancelled":1}]},"unknownMetadata":{"taskEventRows":0,"taskStateRows":0,"taskClassRows":0,"taskTimestampRows":0,"usageProviderRows":0,"usageModelRows":0,"usageTimestampRows":0},"usage":[],"failureClusters":[],"consolidationProposals":[],"stalledTasks":[],"unknownCurrentTaskStates":0}]}"#;
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(
                line.trim_end(),
                "GET /v1/insights/digest?window=7d HTTP/1.1"
            );
            loop {
                line.clear();
                request.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                assert!(!line.is_empty());
            }
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });

    let text = run(data.path(), &["digest", "--endpoint", &endpoint]);
    assert!(text.status.success(), "{:?}", text.stderr);
    let rendered = String::from_utf8(text.stdout).unwrap();
    assert!(rendered.contains("asrv digest"), "{rendered}");
    assert!(rendered.contains("Throughput"), "{rendered}");
    assert!(rendered.contains("Completed"), "{rendered}");
    assert!(rendered.contains('4'), "{rendered}");

    let json = run(data.path(), &["digest", "--endpoint", &endpoint, "--json"]);
    assert!(json.status.success(), "{:?}", json.stderr);
    let report: Value = serde_json::from_slice(&json.stdout).unwrap();
    assert_eq!(report["groups"][0]["throughput"]["knownCompleted"], 4);
    server.join().unwrap();

    let unused_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    unused_listener.set_nonblocking(true).unwrap();
    let unused_endpoint = format!("http://{}", unused_listener.local_addr().unwrap());
    let invalid = run(
        data.path(),
        &["digest", "--endpoint", &unused_endpoint, "--window", "0d"],
    );
    assert!(!invalid.status.success());
    assert!(
        String::from_utf8_lossy(&invalid.stderr).contains("--window must be a positive duration")
    );
    assert_eq!(
        unused_listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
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
    assert_eq!(principal["version"], 1);
    assert_eq!(principal["keys"][0]["keyId"], report["keyId"]);
    assert_eq!(principal["keys"][0]["label"], "owner");
    assert_eq!(principal["keys"][0]["sha256"].as_str().unwrap().len(), 64);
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

#[test]
fn index_rebuild_queues_configured_provider_and_switch_requires_confirmation() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("config.json"),
        r#"{"embeddingProviders":{"local":{"endpoint":"http://127.0.0.1:1/v1","model":"embedding-2","version":"1","dimensions":2,"onPrem":true}}}"#,
    ).unwrap();
    let missing = run(dir.path(), &["index", "rebuild", "--provider", "local"]);
    assert!(!missing.status.success());
    assert!(!dir.path().join("server.db").exists());
    SqliteStorageBackend::open(dir.path()).unwrap();
    let queued = run(
        dir.path(),
        &["index", "rebuild", "--provider", "local", "--json"],
    );
    assert!(queued.status.success(), "{:?}", queued.stderr);
    let queued: Value = serde_json::from_slice(&queued.stdout).unwrap();
    let id = queued["namespaceId"].as_str().unwrap();
    assert_eq!(id.len(), 64);
    assert!(queued["jobId"].is_i64());
    for count in ["written", "failed", "skipped"] {
        assert_eq!(queued[count], 0);
    }
    assert!(queued["upstreamModel"].is_null());

    let status = run(dir.path(), &["index", "status", "--json"]);
    assert!(status.status.success(), "{:?}", status.stderr);
    let status: Value = serde_json::from_slice(&status.stdout).unwrap();
    let [namespace] = status["namespaces"].as_array().unwrap().as_slice() else {
        panic!("expected the staged namespace");
    };
    assert_eq!(namespace["namespaceId"], id);
    assert_eq!(namespace["provider"], "local");
    assert_eq!(namespace["active"], false);
    assert_eq!(namespace["jobState"], "queued");
    assert_eq!(namespace["remaining"], 0);

    let status = run(dir.path(), &["index", "status"]);
    assert!(status.status.success(), "{:?}", status.stderr);
    let stdout = String::from_utf8(status.stdout).unwrap();
    assert!(stdout.contains("local (on-prem)"), "{stdout}");

    let unconfirmed = run(dir.path(), &["index", "switch", "--namespace", id]);
    assert!(!unconfirmed.status.success());
    assert!(
        String::from_utf8(unconfirmed.stderr)
            .unwrap()
            .contains("--confirm")
    );
    let incomplete = run(
        dir.path(),
        &["index", "switch", "--namespace", id, "--confirm"],
    );
    assert!(!incomplete.status.success());
    let refusal = String::from_utf8(incomplete.stderr).unwrap();
    assert!(refusal.contains("no completed rebuild"));
    assert!(refusal.contains("written 0, failed 0, skipped 0, upstream model unavailable"));
}

#[test]
fn vault_push_dry_run_screens_without_network_and_fail_open_defers() {
    let dir = tempdir().unwrap();
    let notes = dir.path().join("notes");
    fs::create_dir(&notes).unwrap();
    fs::write(notes.join("clean.md"), "A searchable record").unwrap();
    let secret = "TOKEN = sample-value";
    fs::write(notes.join("blocked.md"), secret).unwrap();
    fs::write(notes.join("restricted.md"), "A screened note").unwrap();
    let policy = dir.path().join("screening.json");
    fs::write(&policy, r#"{"denyPaths":["notes/restricted.md"]}"#).unwrap();
    let vault = format!("vault:{}", dir.path().display());
    let args = [
        "push",
        "--machine-id",
        "fixture",
        "--vmem-vault",
        &vault,
        "--policy-file",
        policy.to_str().unwrap(),
        "--endpoint",
        "http://127.0.0.1:0",
        "--json",
    ];
    let preview = run(dir.path(), &[args.as_slice(), &["--dry-run"]].concat());
    assert!(preview.status.success(), "{:?}", preview.stderr);
    let report: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(report["candidates"], 1);
    assert_eq!(report["droppedSecret"], 1);
    assert_eq!(report["droppedDenyPath"], 1);
    assert_eq!(report["uploaded"], 0);
    for stream in [&preview.stdout, &preview.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains(secret));
    }
    assert_eq!(report["dryRun"], true);
    let deferred = run(dir.path(), &[args.as_slice(), &["--fail-open"]].concat());
    assert!(deferred.status.success(), "{:?}", deferred.stderr);
    let report: Value = serde_json::from_slice(&deferred.stdout).unwrap();
    assert_eq!(report["deferred"], true);
    assert_eq!(report["uploaded"], 0);
    let unreachable = run(dir.path(), &args);
    assert!(!unreachable.status.success());
    let error = String::from_utf8_lossy(&unreachable.stderr);
    assert!(error.contains("the server did not respond"), "{error}");
    assert!(error.contains("re-run asrv push"), "{error}");
    for stream in [
        &unreachable.stdout,
        &unreachable.stderr,
        &deferred.stdout,
        &deferred.stderr,
    ] {
        assert!(!String::from_utf8_lossy(stream).contains(secret));
    }
    assert_eq!(
        fs::read_to_string(notes.join("clean.md")).unwrap(),
        "A searchable record"
    );
    assert!(!dir.path().join("server.db").exists());
}

#[cfg(unix)]
#[test]
fn amem_push_checks_version_and_requires_a_complete_read_only_export() {
    use std::os::unix::fs::PermissionsExt;

    let data = tempdir().unwrap();
    let home = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let amem = bin.path().join("amem");
    fs::write(
        &amem,
        r#"#!/bin/sh
if [ "$#" = 1 ] && [ "$1" = --version ]; then
    /bin/cat "$AMEM_HOME/version"
    exit $?
fi
[ "$*" = 'project export example.test/team/repo --format jsonl --read-only' ] || exit 9
/bin/cat "$AMEM_HOME/export"
"#,
    )
    .unwrap();
    fs::set_permissions(amem, fs::Permissions::from_mode(0o700)).unwrap();
    let invoke = |amem_home: &Path, extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("ASRV_HOME", data.path())
            .env("PATH", bin.path())
            .args(["push", "--amem-home"])
            .arg(amem_home)
            .args(["--amem-project", "example.test/team/repo", "--json"])
            .args(extra)
            .output()
            .unwrap()
    };
    let empty = invoke(Path::new(""), &["--dry-run"]);
    assert!(!empty.status.success());
    let error = String::from_utf8_lossy(&empty.stderr);
    assert!(
        error.contains("--amem-home <DIR>") && error.contains("none was supplied"),
        "{error}"
    );
    for dir in [" ", " memory", "memory "] {
        let refused = invoke(Path::new(dir), &["--dry-run"]);
        assert!(!refused.status.success());
        let error = String::from_utf8_lossy(&refused.stderr);
        assert!(error.contains("--amem-home must be a nonempty"), "{error}");
        assert!(
            error.contains("Pass the intended memory directory"),
            "{error}"
        );
    }
    fs::write(home.path().join("version"), "amem 0.48.0\n").unwrap();
    let old = invoke(home.path(), &["--dry-run"]);
    assert!(!old.status.success());
    assert!(String::from_utf8_lossy(&old.stderr).contains("0.49.0"));

    fs::write(home.path().join("version"), "amem 0.49.0\n").unwrap();
    let fixture = include_str!("../../asrv-server/tests/fixtures/amem-v0.49.0.jsonl");
    let trailer = |incomplete, exported| {
        serde_json::json!({"schema":"agent-mem.project-read-only-export/v1",
            "type":"trailer","incomplete":incomplete,"exported":exported,"withheld":0})
    };
    fs::write(home.path().join("export"), trailer(true, 0).to_string()).unwrap();
    let incomplete = invoke(
        home.path(),
        &["--endpoint", "http://127.0.0.1:1", "--fail-open"],
    );
    assert!(!incomplete.status.success());
    assert!(String::from_utf8_lossy(&incomplete.stderr).contains("incomplete coverage"));

    fs::write(
        home.path().join("export"),
        format!("{fixture}{}\n", trailer(false, 1)),
    )
    .unwrap();
    let preview = invoke(home.path(), &["--endpoint", "invalid", "--dry-run"]);
    assert!(preview.status.success(), "{:?}", preview.stderr);
    let output: Value = serde_json::from_slice(&preview.stdout).unwrap();
    assert_eq!(output["candidates"], 1);
    assert_eq!(output["uploaded"], 0);
    assert_eq!(output["skippedSessionless"], 0);
    assert!(output["dryRun"].as_bool().unwrap());
    let deferred = invoke(
        home.path(),
        &["--endpoint", "http://127.0.0.1:1", "--fail-open"],
    );
    assert!(deferred.status.success(), "{:?}", deferred.stderr);
    let output: Value = serde_json::from_slice(&deferred.stdout).unwrap();
    assert!(output["deferred"].as_bool().unwrap());

    let write_export = |key: &str, value: Value| {
        let mut row: serde_json::Map<String, Value> = serde_json::from_str(fixture).unwrap();
        for metadata in ["entryId", "contentHash", "machineId", "id"] {
            row.remove(metadata);
        }
        row.insert(key.into(), value);
        let id = asrv_server::ingest::amem_hash(&row, false)[..32].to_owned();
        row.insert("id".into(), serde_json::json!(id));
        let hash = asrv_server::ingest::amem_hash(&row, true);
        row.insert("entryId".into(), serde_json::json!(id));
        row.insert("contentHash".into(), serde_json::json!(hash));
        row.insert("machineId".into(), row["machine"].clone());
        fs::write(
            home.path().join("export"),
            format!("{}\n{}\n", Value::Object(row), trailer(false, 1)),
        )
        .unwrap();
    };
    let secret = "TOKEN = fixture-secret-value";
    write_export("text", serde_json::json!(secret));
    let screened = invoke(home.path(), &["--endpoint", "http://127.0.0.1:1"]);
    assert!(screened.status.success(), "{:?}", screened.stderr);
    let output: Value = serde_json::from_slice(&screened.stdout).unwrap();
    assert_eq!(output["candidates"], 0);
    assert_eq!(output["uploaded"], 0);
    assert_eq!(output["droppedSecret"], 1);
    for stream in [&screened.stdout, &screened.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains(secret));
    }

    write_export("about", serde_json::json!(["path:restricted/fixture.md"]));
    let policy = data.path().join("screening.json");
    fs::write(&policy, r#"{"denyPaths":["restricted/fixture.md"]}"#).unwrap();
    let denied = invoke(
        home.path(),
        &[
            "--endpoint",
            "http://127.0.0.1:1",
            "--policy-file",
            policy.to_str().unwrap(),
        ],
    );
    assert!(denied.status.success(), "{:?}", denied.stderr);
    let output: Value = serde_json::from_slice(&denied.stdout).unwrap();
    assert_eq!(output["candidates"], 0);
    assert_eq!(output["uploaded"], 0);
    assert_eq!(output["droppedDenyPath"], 1);
}

#[test]
fn proposals_list_passes_page_filters_and_renders_json_and_text() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        time::Duration,
    };

    let data = tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(
                line.trim_end(),
                "GET /v1/proposals?target=amem&scope=example.test%2Fteam%2Frepo&status=pending&limit=1&afterId=4 HTTP/1.1"
            );
            loop {
                line.clear();
                request.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                assert!(!line.is_empty());
            }
            let body = r#"{"items":[{"id":5,"kind":"finding","status":"pending","origin":"model-derived","payload":{"text":"Candidate text"}}],"nextAfterId":5}"#;
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            ).unwrap();
        }
    });
    let args = [
        "proposals",
        "list",
        "--endpoint",
        &endpoint,
        "--target",
        "amem",
        "--scope",
        "example.test/team/repo",
        "--limit",
        "1",
        "--after-id",
        "4",
    ];
    let json_args = [args.as_slice(), &["--json"]].concat();
    let json_output = run(data.path(), &json_args);
    assert!(json_output.status.success(), "{:?}", json_output.stderr);
    let page: Value = serde_json::from_slice(&json_output.stdout).unwrap();
    assert_eq!(page["items"][0]["origin"], "model-derived");
    assert_eq!(page["items"][0]["payload"]["text"], "Candidate text");
    assert_eq!(page["nextAfterId"], 5);

    let text_output = run(data.path(), &args);
    assert!(text_output.status.success(), "{:?}", text_output.stderr);
    let text = String::from_utf8(text_output.stdout).unwrap();
    assert!(text.contains("Proposals"));
    assert!(text.contains("finding"));
    assert!(text.contains("Next --after-id"));
    server.join().unwrap();
}

#[test]
fn proposals_list_rejects_invalid_scope_before_connecting() {
    let data = tempdir().unwrap();
    for (target, scope, hint) in [
        ("vmem", "team/vault", "vault ID"),
        ("amem", " ", "project ID"),
    ] {
        let invalid = run(
            data.path(),
            &[
                "proposals",
                "list",
                "--target",
                target,
                "--scope",
                scope,
                "--endpoint",
                "invalid",
            ],
        );
        assert!(!invalid.status.success());
        let error = String::from_utf8_lossy(&invalid.stderr);
        assert!(error.contains("invalid --scope"), "{error}");
        assert!(error.contains(hint), "{error}");
    }
}

#[test]
fn proposals_export_refuses_nonempty_destination_before_connecting() {
    let data = tempdir().unwrap();
    let out = data.path().join("exports");
    fs::create_dir(&out).unwrap();
    let existing = out.join("proposal-1-summary.json");
    fs::write(&existing, "existing export").unwrap();
    let result = run(
        data.path(),
        &[
            "proposals",
            "export",
            "--target",
            "vmem",
            "--vault",
            "vault",
            "--out",
            out.to_str().unwrap(),
            "--endpoint",
            "invalid",
        ],
    );
    assert!(!result.status.success());
    let error = String::from_utf8_lossy(&result.stderr);
    assert!(
        error.contains("the --out directory is not empty"),
        "{error}"
    );
    assert!(
        error.contains("Choose a new or empty --out directory"),
        "{error}"
    );
    assert_eq!(fs::read_to_string(existing).unwrap(), "existing export");
    assert_eq!(fs::read_dir(out).unwrap().count(), 1);
}

#[test]
fn reviewed_assertion_export_refuses_whole_batch_and_ack_leaves_pending() {
    use asrv_storage::{
        IndexItem, ItemKey, ItemScope, NewProposal, PrivacyTier, ProposalQuery, ProposalStatus,
        ProposalTarget,
    };
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        sync::Arc,
        time::Duration,
    };

    let data = tempdir().unwrap();
    let out = tempdir().unwrap();
    let storage = Arc::new(asrv_storage::SqliteStorageBackend::open(data.path()).unwrap());
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/vault-mem-v0.22.1-fact.json")).unwrap();
    let hash = fixture["fact"]["contentHash"].as_str().unwrap();
    let key = ItemKey {
        scope: ItemScope::Vmem,
        scope_id: "fixture".into(),
        item_id: "alpha".into(),
    };
    storage
        .upsert_items(&[IndexItem {
            key: &key,
            machine_id: "fixture",
            session_id: None,
            content_sha256: hash,
            body: fixture["note"].as_str().unwrap(),
            privacy_tier: PrivacyTier::Private,
        }])
        .unwrap();
    let timestamp = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap();
    let created_at = format!("{}.000Z", &timestamp[..19]);
    let draft = |vault, hash| {
        serde_json::from_value::<NewProposal>(json!({
            "target":"vmem","scope":vault,"kind":"assertion","expectedSha":hash,
            "producer":{"provider":"fixture","model":"served-model","version":"1",
                "promptSha256":"a".repeat(64),"createdAt":created_at},
            "sourceRefs":[{"kind":"vmem","id":"alpha","sha256":hash}],
            "payload":{"subject":"s:alpha","relation":"status","value":"active",
                "validFrom":"2026-01","evidenceQuote":"The project is active.","expectedSha":hash},
        }))
        .unwrap()
    };
    let id = storage.insert_proposal(&draft("fixture", hash)).unwrap();
    let wrong = storage.insert_proposal(&draft("other", hash)).unwrap();
    let stale = storage
        .insert_proposal(&draft("fixture", &"b".repeat(64)))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server_storage = Arc::clone(&storage);
    let server = std::thread::spawn(move || {
        for _ in 0..7 {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let first_line = std::mem::take(&mut line);
            let mut length = 0;
            loop {
                line.clear();
                request.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                assert!(!line.is_empty());
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let value = if first_line.starts_with("POST /v1/proposals/stale-all/ack ") {
                assert_eq!(
                    serde_json::from_slice::<Value>(&bytes).unwrap(),
                    json!({"target":"vmem","scope":"fixture"})
                );
                json!({"acknowledged":server_storage.ack_stale_proposals(ProposalTarget::Vmem, "fixture").unwrap()})
            } else if first_line.starts_with("POST ") {
                assert_eq!(
                    first_line.trim_end(),
                    format!("POST /v1/proposals/{id}/ack HTTP/1.1")
                );
                let input: asrv_storage::ProposalAck = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(input.status, ProposalStatus::Applied);
                assert_eq!(input.local_receipt_id.as_deref(), Some("receipt-1"));
                serde_json::to_value(server_storage.ack_proposal(id, &input).unwrap()).unwrap()
            } else {
                assert!(
                    first_line
                        .starts_with("GET /v1/proposals?target=vmem&scope=fixture&status=pending&")
                );
                let page = server_storage
                    .list_proposals(&ProposalQuery {
                        target: ProposalTarget::Vmem,
                        scope: "fixture".into(),
                        status: ProposalStatus::Pending,
                        after_id: 0,
                        limit: 50,
                    })
                    .unwrap();
                serde_json::to_value(page).unwrap()
            };
            let body = value.to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });

    let id_arg = id.to_string();
    let wrong_arg = wrong.to_string();
    let stale_arg = stale.to_string();
    let export = |destination, extra: &[&str]| {
        let mut args = vec![
            "proposals",
            "export",
            "--target",
            "vmem",
            "--vault",
            "fixture",
            "--out",
            destination,
            "--endpoint",
            &endpoint,
        ];
        args.extend_from_slice(extra);
        run(data.path(), &args)
    };

    let invalid_prefix = run(
        data.path(),
        &[
            "proposals",
            "export",
            "--target",
            "vmem",
            "--vault",
            "fixture",
            "--out",
            out.path().to_str().unwrap(),
            "--assertion",
            &id_arg,
            "--evidence-prefix",
            "../vault",
            "--endpoint",
            "invalid",
        ],
    );
    assert!(!invalid_prefix.status.success());
    assert!(String::from_utf8_lossy(&invalid_prefix.stderr).contains("invalid --evidence-prefix"));
    let unnamed = export("-", &[]);
    assert!(unnamed.status.success(), "{:?}", unnamed.stderr);
    let bundle: Value = serde_json::from_slice(&unnamed.stdout).unwrap();
    assert_eq!(bundle["skippedAssertions"], 1);
    assert_eq!(bundle["intake"], json!([]));

    let wrong_vault = export(
        out.path().to_str().unwrap(),
        &[
            "--assertion",
            &id_arg,
            "--assertion",
            &wrong_arg,
            "--evidence-prefix",
            "vault",
        ],
    );
    assert!(!wrong_vault.status.success());
    assert!(
        String::from_utf8_lossy(&wrong_vault.stderr).contains("not pending in the requested vault")
    );
    assert_eq!(fs::read_dir(out.path()).unwrap().count(), 0);

    let stale_run = export(
        out.path().to_str().unwrap(),
        &["--assertion", &stale_arg, "--evidence-prefix", "vault"],
    );
    assert!(!stale_run.status.success());
    assert!(
        String::from_utf8_lossy(&stale_run.stderr).contains("not pending in the requested vault")
    );
    assert_eq!(fs::read_dir(out.path()).unwrap().count(), 0);

    let selected = export(
        out.path().to_str().unwrap(),
        &[
            "--assertion",
            &id_arg,
            "--declare",
            "s:alpha",
            "--evidence-prefix",
            "vault",
        ],
    );
    assert!(selected.status.success(), "{:?}", selected.stderr);
    let fact: Value = serde_json::from_slice(
        &fs::read(out.path().join(format!("proposal-{id}-fact.json"))).unwrap(),
    )
    .unwrap();
    let mut expected = fixture["fact"].clone();
    expected["createdAt"] = json!(created_at);
    assert_eq!(fact, expected);

    let ack = run(
        data.path(),
        &[
            "proposals",
            "ack",
            &id_arg,
            "--status",
            "applied",
            "--receipt",
            "receipt-1",
            "--endpoint",
            &endpoint,
            "--json",
        ],
    );
    assert!(ack.status.success(), "{:?}", ack.stderr);
    let ack: Value = serde_json::from_slice(&ack.stdout).unwrap();
    assert_eq!(ack["status"], "applied");
    let list = run(
        data.path(),
        &[
            "proposals",
            "list",
            "--target",
            "vmem",
            "--scope",
            "fixture",
            "--endpoint",
            &endpoint,
            "--json",
        ],
    );
    assert!(list.status.success(), "{:?}", list.stderr);
    let page: Value = serde_json::from_slice(&list.stdout).unwrap();
    assert!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["id"] != id)
    );
    let bulk = run(
        data.path(),
        &[
            "proposals",
            "ack",
            "--stale-all",
            "--target",
            "vmem",
            "--scope",
            "fixture",
            "--endpoint",
            &endpoint,
            "--json",
        ],
    );
    assert!(bulk.status.success(), "{:?}", bulk.stderr);
    assert_eq!(
        serde_json::from_slice::<Value>(&bulk.stdout).unwrap()["acknowledged"],
        1
    );
    server.join().unwrap();
}

#[test]
fn amem_reconciliation_requires_an_explicit_project() {
    let dir = tempdir().unwrap();
    let result = run(
        dir.path(),
        &[
            "push",
            "--amem-home",
            dir.path().to_str().unwrap(),
            "--machine-id",
            "0123456789abcdef",
            "--amem-reconcile",
            "--dry-run",
        ],
    );
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("--amem-project"));
}

#[test]
fn access_service_token_uses_the_two_file_backed_headers() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        time::Duration,
    };

    let data = tempdir().unwrap();
    let id = data.path().join("service-id");
    let secret = data.path().join("service-secret");
    fs::write(&id, "fixture-client.access\n").unwrap();
    fs::write(&secret, "fixture-header-secret\r\n").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        for (expected_request, body) in [
            (
                "GET /v1/health HTTP/1.1",
                r#"{"ok":true,"version":"0.1.0","storage":"sqlite","schemaVersion":9}"#,
            ),
            (
                "GET /v1/proposals?target=vmem&scope=vault&status=pending&limit=20 HTTP/1.1",
                r#"{"items":[],"nextAfterId":null}"#,
            ),
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(line.trim_end(), expected_request);
            let mut seen_id = false;
            let mut seen_secret = false;
            loop {
                line.clear();
                request.read_line(&mut line).unwrap();
                if line == "\r\n" {
                    break;
                }
                let (name, value) = line.split_once(':').unwrap();
                if name.eq_ignore_ascii_case("cf-access-client-id") {
                    assert_eq!(value.trim(), "fixture-client.access");
                    seen_id = true;
                }
                if name.eq_ignore_ascii_case("cf-access-client-secret") {
                    assert_eq!(value.trim(), "fixture-header-secret");
                    seen_secret = true;
                }
            }
            assert!(seen_id && seen_secret);
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let args = [
        "--access-client-id-file",
        id.to_str().unwrap(),
        "--access-client-secret-file",
        secret.to_str().unwrap(),
    ];
    let result = run(
        data.path(),
        &[&["health", "--endpoint", &endpoint, "--json"][..], &args].concat(),
    );
    assert!(result.status.success(), "{:?}", result.stderr);
    let list = run(
        data.path(),
        &[
            &[
                "proposals",
                "list",
                "--target",
                "vmem",
                "--scope",
                "vault",
                "--endpoint",
                &endpoint,
                "--json",
            ][..],
            &args,
        ]
        .concat(),
    );
    assert!(list.status.success(), "{:?}", list.stderr);
    server.join().unwrap();
    let cleartext = run(
        data.path(),
        &[&["status", "--endpoint", "http://example.test"][..], &args].concat(),
    );
    assert!(!cleartext.status.success());
    assert!(
        String::from_utf8_lossy(&cleartext.stderr).contains("plain HTTP is limited to loopback")
    );
    for output in [
        &result.stdout,
        &result.stderr,
        &list.stdout,
        &list.stderr,
        &cleartext.stdout,
        &cleartext.stderr,
    ] {
        assert!(!String::from_utf8_lossy(output).contains("fixture-header-secret"));
    }
}

#[test]
fn token_rotate_and_revoke_commands_keep_separate_keys() {
    let dir = tempdir().unwrap();
    let owner = dir.path().join("owner.token");
    let machine = dir.path().join("machine.token");
    let output = run(
        dir.path(),
        &[
            "token",
            "create",
            "--out",
            owner.to_str().unwrap(),
            "--json",
        ],
    );
    assert!(output.status.success(), "{:?}", output.stderr);
    let output = run(
        dir.path(),
        &[
            "token",
            "rotate",
            "--label",
            "machine",
            "--machine-id",
            "fixture",
            "--out",
            machine.to_str().unwrap(),
            "--json",
        ],
    );
    assert!(output.status.success(), "{:?}", output.stderr);
    let key: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(key.get("token").is_none());
    let machine_before = fs::read(&machine).unwrap();
    let key_id = key["keyId"].as_str().unwrap();
    let output = run(
        dir.path(),
        &["token", "revoke", "--key-id", key_id, "--json"],
    );
    assert!(output.status.success(), "{:?}", output.stderr);
    assert_eq!(fs::read(&machine).unwrap(), machine_before);
    assert!(owner.is_file());
}

#[test]
fn storage_commands_refuse_a_schema_newer_than_the_binary() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("config.json"),
        r#"{"embeddingProviders":{"local":{"endpoint":"http://127.0.0.1:1/v1","model":"fixture","version":"1","dimensions":2,"onPrem":true}}}"#,
    ).unwrap();
    let database = dir.path().join("server.db");
    let mut connection = asrv_index::open(&database).unwrap();
    asrv_index::migrate(&mut connection, &[""; 1000]).unwrap();
    drop(connection);
    let original = fs::read(&database).unwrap();
    let destination = dir.path().join("backup.db");
    // Reserve the port so a server that unexpectedly gets past the schema check exits too.
    let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = reserved.local_addr().unwrap().port().to_string();
    for args in [
        vec!["backup", "--out", destination.to_str().unwrap()],
        vec!["serve", "--port", &port, "--no-worker"],
        vec!["index", "rebuild", "--provider", "local"],
        vec!["index", "switch", "--namespace", "fixture", "--confirm"],
    ] {
        let result = run(dir.path(), &args);
        assert!(!result.status.success(), "{args:?}");
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("binary older than data"), "{args:?} {error}");
        assert!(error.contains("database schema 1000"), "{args:?} {error}");
        assert!(
            error.contains("Run a newer asrv binary"),
            "{args:?} {error}"
        );
    }
    assert!(!destination.exists());
    assert_eq!(fs::read(database).unwrap(), original);
}

#[cfg(unix)]
#[test]
fn amem_reconcile_sends_screened_ids_and_reports_a_superseded_barrier() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        time::Duration,
    };

    let data = tempdir().unwrap();
    let home = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let executable = bin.path().join("amem");
    fs::write(
        &executable,
        r#"#!/bin/sh
if [ "$*" = --version ]; then
    printf 'amem 0.49.0\n'
    exit 0
fi
[ "$*" = 'project export example.test/team/repo --format jsonl --read-only' ] || exit 9
/bin/cat "$AMEM_HOME/export"
"#,
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    let fixture = include_str!("../../asrv-server/tests/fixtures/amem-v0.49.0.jsonl");
    let clean: Value = serde_json::from_str(fixture).unwrap();
    let machine = clean["machineId"].as_str().unwrap();
    let project = clean["project"].as_str().unwrap();
    fs::write(
        home.path().join("machine.json"),
        json!({"id":machine}).to_string(),
    )
    .unwrap();
    let policy = data.path().join("screen.json");
    fs::write(&policy, r#"{"denyPaths":["restricted/fixture.md"]}"#).unwrap();
    let withheld = 3;
    let screened = |project: &str| {
        let mut note = clean.as_object().unwrap().clone();
        for field in ["id", "entryId", "machineId", "contentHash"] {
            note.remove(field);
        }
        note.insert("project".into(), json!(project));
        note.insert("about".into(), json!(["path:restricted/fixture.md"]));
        let sha = asrv_server::ingest::amem_hash(&note, false);
        let id = &sha[..32];
        note.insert("id".into(), json!(id));
        let content_hash = asrv_server::ingest::amem_hash(&note, true);
        note.insert("entryId".into(), json!(id));
        note.insert("machineId".into(), json!(machine));
        note.insert("contentHash".into(), json!(content_hash));
        Value::Object(note)
    };
    let local_screened = screened(project);
    let other_screened = screened("other-project");
    fs::write(
        home.path().join("export"),
        format!(
            "{fixture}{local_screened}\n{other_screened}\n{}\n",
            json!({"type":"trailer","schema":"agent-mem.project-read-only-export/v1",
            "incomplete":false,"exported":3,"withheld":withheld})
        ),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let expected_machine = machine.to_owned();
    let expected_project = project.to_owned();
    let expected_screened = local_screened["entryId"].clone();
    let expected_clean = clean["entryId"].clone();
    let server = std::thread::spawn(move || {
        for (index, path) in [
            "/v1/ingest/amem/reconcile/begin",
            "/v1/ingest/amem",
            "/v1/ingest/amem/reconcile",
        ]
        .into_iter()
        .cycle()
        .take(6)
        .enumerate()
        {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(line.trim_end(), format!("POST {path} HTTP/1.1"));
            let mut length = 0;
            loop {
                line.clear();
                request.read_line(&mut line).unwrap();
                assert!(!line.is_empty());
                if line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let input: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(input["machineId"], expected_machine);
            assert_eq!(input["projectId"], expected_project);
            let barrier = if index < 3 { 11 } else { 12 };
            let (status, reply) = match index % 3 {
                0 => ("200 OK", json!({"barrier":barrier})),
                1 => {
                    assert_eq!(input["items"].as_array().unwrap().len(), 1);
                    assert_eq!(input["items"][0]["entryId"], expected_clean);
                    (
                        "200 OK",
                        json!({"uploaded":1,"deduped":0,"droppedSecret":0,
                        "droppedDenyPath":0,"droppedPii":0,"queuedEmbeddings":0}),
                    )
                }
                _ => {
                    assert_eq!(input["barrier"], barrier);
                    assert_eq!(input["entryIds"], json!([expected_clean]));
                    assert_eq!(input["screenedEntryIds"], json!([expected_screened]));
                    if index < 3 {
                        ("200 OK", json!({"removed":2}))
                    } else {
                        (
                            "409 Conflict",
                            json!({"error":"amem_reconciliation_superseded"}),
                        )
                    }
                }
            };
            let body = reply.to_string();
            write!(stream,"HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let reconcile = |machine, endpoint| {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", bin.path())
            .env("ASRV_HOME", data.path())
            .args(["push", "--amem-reconcile", "--amem-home"])
            .arg(home.path())
            .args([
                "--amem-project",
                project,
                "--machine-id",
                machine,
                "--endpoint",
                endpoint,
                "--policy-file",
            ])
            .arg(&policy)
            .arg("--json")
            .output()
            .unwrap()
    };
    let wrong = reconcile("ffeeddccbbaa9988", "invalid");
    assert!(!wrong.status.success());
    assert!(String::from_utf8_lossy(&wrong.stderr).contains("does not match the memory home"));
    let success = reconcile(machine, &endpoint);
    assert!(success.status.success(), "{:?}", success.stderr);
    let counts: Value = serde_json::from_slice(&success.stdout).unwrap();
    assert_eq!(counts["reconciledRemoved"], 2);
    assert_eq!(counts["withheldAmem"], withheld);
    assert_eq!(counts["droppedDenyPath"], 2);
    let stale = reconcile(machine, &endpoint);
    assert!(!stale.status.success());
    let error = String::from_utf8_lossy(&stale.stderr);
    assert!(error.contains("amem_reconciliation_superseded"), "{error}");
    assert!(
        error.contains("Re-run asrv push --amem-reconcile"),
        "{error}"
    );
    server.join().unwrap();
}

#[test]
fn sqlite_backup_refuses_postgres_before_opening_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config.json"),
        r#"{"storage":{"driver":"postgres","url":"postgres://fixture:never-print-this@database.example.test/fixture"}}"#,
    )
    .unwrap();
    let dest = dir.path().join("backup.db");
    let output = run(dir.path(), &["backup", "--out", dest.to_str().unwrap()]);
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(error.contains("storage.driver is postgres"), "{error}");
    assert!(error.contains("pg_dump"), "{error}");
    assert!(!error.contains("never-print-this"));
    assert!(!dest.exists());
    assert!(!dir.path().join("server.db").exists());
}

#[cfg(not(feature = "postgres"))]
#[test]
fn index_admin_requires_postgres_feature_for_postgres_storage() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("config.json"),
        r#"{"storage":{"driver":"postgres"},"embeddingProviders":{"local":{"endpoint":"http://127.0.0.1:1/v1","model":"fixture-embed","version":"1","dimensions":2,"onPrem":true}}}"#,
    ).unwrap();
    for args in [
        &["index", "rebuild", "--provider", "local"][..],
        &["index", "switch", "--namespace", "fixture", "--confirm"],
    ] {
        let result = run(dir.path(), args);
        assert!(!result.status.success());
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(error.contains("no PostgreSQL backend"), "{error}");
        assert!(
            error.contains("rebuild asrv with --features postgres"),
            "{error}"
        );
    }
    assert!(!dir.path().join("server.db").exists());
}

#[cfg(feature = "postgres")]
#[tokio::test]
async fn serve_selects_postgres_and_routes_ingest_search_and_status() {
    use std::{net::TcpListener, process::Stdio, time::Duration};

    use serde_json::json;
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let Ok(url) = std::env::var("ASRV_TEST_PG_URL") else {
        return;
    };
    let dir = tempdir().unwrap();
    let provider = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider_address = provider.local_addr().unwrap();
    let fake = tokio::spawn(async move {
        let (mut request, _) = provider.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            assert!(head.len() < 4096);
            head.push(request.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"POST /v1/embeddings HTTP/1.1\r\n"));
        let length = std::str::from_utf8(&head)
            .unwrap()
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .map(|(_, value)| value.trim().parse::<usize>().unwrap())
            .unwrap();
        let mut input = vec![0; length];
        request.read_exact(&mut input).await.unwrap();
        let input: Value = serde_json::from_slice(&input).unwrap();
        assert_eq!(input["input"], json!(["fixture evidence"]));
        let body = r#"{"model":"fixture-embed","data":[{"index":0,"embedding":[1.0,0.0]}]}"#;
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        request.write_all(reply.as_bytes()).await.unwrap();
    });
    fs::write(
        dir.path().join("config.json"),
        json!({
            "storage": {"driver":"sqlite","url":"invalid-fixture-url"},
            "embeddingProviders": {"local": {
                "endpoint": format!("http://{provider_address}/v1"),
                "model": "fixture-embed",
                "version": "1",
                "dimensions": 2,
                "onPrem": true
            }, "oversized": {
                "endpoint": format!("http://{provider_address}/v1"),
                "model": "fixture-oversized",
                "version": "1",
                "dimensions": 16001,
                "onPrem": true
            }}
        })
        .to_string(),
    )
    .unwrap();
    let postgres_command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_asrv"));
        command
            .env_clear()
            .env("ASRV_HOME", dir.path())
            .env("ASRV_STORAGE_DRIVER", "postgres")
            .env("ASRV_STORAGE_URL", &url);
        command
    };
    let refuse_uninitialized = || {
        for args in [
            &["index", "rebuild", "--provider", "local"][..],
            &["index", "switch", "--namespace", "fixture", "--confirm"],
        ] {
            let output = postgres_command().args(args).output().unwrap();
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(!output.status.success());
            assert!(error.contains("no recorded asrv migrations"), "{error}");
            assert!(
                error.contains("Start asrv serve once or check the storage URL"),
                "{error}"
            );
        }
    };
    refuse_uninitialized();

    let source = tempdir().unwrap();
    SqliteStorageBackend::open(source.path())
        .unwrap()
        .upsert_machine(MachineMeta {
            machine_id: "migrated-machine",
            last_seen_at: 1,
        })
        .unwrap();
    let source_url = format!("sqlite://{}", source.path().join("server.db").display());
    let migrate = |mode: &str| -> Value {
        let output = run(
            source.path(),
            &[
                "storage",
                "migrate",
                "--from",
                &source_url,
                "--to",
                &url,
                mode,
                "--json",
            ],
        );
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let preview = migrate("--dry-run");
    assert_eq!(preview["cutoverReady"], false);
    refuse_uninitialized();
    let migrated = migrate("--confirm");
    assert_eq!(migrated["cutoverReady"], true);
    assert_eq!(preview["tables"], migrated["tables"]);
    assert!(
        migrated["tables"]
            .as_array()
            .unwrap()
            .iter()
            .any(|table| { table["table"] == "machines" && table["rows"] == 1 })
    );

    let oversized = postgres_command()
        .args(["index", "rebuild", "--provider", "oversized"])
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&oversized.stderr);
    assert!(!oversized.status.success());
    assert!(error.contains("16000 embedding dimensions"), "{error}");
    assert!(
        error.contains("Choose a smaller embedding model or use the sqlite driver"),
        "{error}"
    );

    let token_path = dir.path().join("token");
    assert!(
        run(
            dir.path(),
            &["token", "create", "--out", token_path.to_str().unwrap()]
        )
        .status
        .success()
    );
    let client_token = dir.path().join("machine-token");
    assert!(
        run(
            dir.path(),
            &[
                "token",
                "rotate",
                "--label",
                "fixture",
                "--machine-id",
                "fixture",
                "--out",
                client_token.to_str().unwrap()
            ]
        )
        .status
        .success()
    );
    let token = fs::read_to_string(client_token).unwrap();

    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    drop(socket);
    struct Server(std::process::Child);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let _server = Server(
        postgres_command()
            .args(["serve", "--port", &address.port().to_string()])
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap(),
    );
    let base = format!("http://{address}");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let mut ready = false;
    for _ in 0..30 {
        if let Ok(response) = client.get(format!("{base}/v1/health")).send().await
            && response.status().is_success()
        {
            let health: Value = response.json().await.unwrap();
            assert_eq!(health["storage"], "postgres");
            ready = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ready, "PostgreSQL-backed server did not become healthy");
    let health = run(dir.path(), &["health", "--endpoint", &base, "--json"]);
    assert!(
        health.status.success(),
        "{}",
        String::from_utf8_lossy(&health.stderr)
    );
    let health: Value = serde_json::from_slice(&health.stdout).unwrap();
    assert_eq!(health["storage"], "postgres");
    let fixture = dir
        .path()
        .file_name()
        .unwrap()
        .to_string_lossy()
        .trim_start_matches('.')
        .to_string();
    let body = "fixture evidence";
    let sha = format!("{:x}", Sha256::digest(body));
    let ingest: Value = client
        .post(format!("{base}/v1/ingest/vmem"))
        .bearer_auth(token.trim())
        .json(
            &json!({"machineId":"fixture","vaultId":fixture,"streamRevision":1,
            "items":[{"stem":"fixture","body":body,"contentSha256":sha,"privacyTier":"standard"}]}),
        )
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(ingest["uploaded"], 1);
    let search: Value = client
        .post(format!("{base}/v1/search"))
        .bearer_auth(token.trim())
        .json(&json!({"query":"evidence","mode":"lexical","scope":"vmem","vaultId":fixture}))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(search["hits"][0]["contentSha256"], sha);
    let status: Value = client
        .get(format!("{base}/v1/status"))
        .bearer_auth(token.trim())
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(status["storage"], "postgres");
    let takeover = run(
        dir.path(),
        &[
            "vault",
            "takeover",
            "--vault",
            &fixture,
            "--machine",
            "other",
            "--endpoint",
            &base,
            "--token-file",
            token_path.to_str().unwrap(),
            "--json",
        ],
    );
    assert!(
        takeover.status.success(),
        "{}",
        String::from_utf8_lossy(&takeover.stderr)
    );
    let audit: Value = serde_json::from_slice(&takeover.stdout).unwrap();
    assert_eq!(audit["previousMachineId"], "fixture");
    assert_eq!(audit["machineId"], "other");
    let staged = postgres_command()
        .args(["index", "rebuild", "--provider", "local", "--json"])
        .output()
        .unwrap();
    assert!(
        staged.status.success(),
        "{}",
        String::from_utf8_lossy(&staged.stderr)
    );
    let staged: Value = serde_json::from_slice(&staged.stdout).unwrap();
    let namespace = staged["namespaceId"].as_str().unwrap().to_owned();
    assert!(staged["jobId"].is_i64());
    tokio::time::timeout(Duration::from_secs(10), fake)
        .await
        .expect("worker reached the loopback embedding provider")
        .unwrap();

    let switched = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let output = postgres_command()
                .args([
                    "index",
                    "switch",
                    "--namespace",
                    &namespace,
                    "--confirm",
                    "--json",
                ])
                .output()
                .unwrap();
            if output.status.success() {
                break serde_json::from_slice::<Value>(&output.stdout).unwrap();
            }
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(error.contains("no completed rebuild"), "{error}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("embedding worker completed the rebuild");
    assert_eq!(switched["namespaceId"], namespace);
    assert_eq!(switched["written"], 1);
    assert_eq!(switched["failed"], 0);
    assert_eq!(switched["skipped"], 0);
    assert_eq!(switched["upstreamModel"], "fixture-embed");

    let active = tokio::task::spawn_blocking(move || {
        asrv_storage::PostgresStorageBackend::connect(&url, "asrv")
            .unwrap()
            .active_embedding_namespace()
            .unwrap()
    })
    .await
    .unwrap();
    assert_eq!(active.as_deref(), Some(namespace.as_str()));
    assert!(!dir.path().join("server.db").exists());
}

#[cfg(feature = "postgres")]
#[test]
fn storage_migrate_requires_confirmation_before_opening_either_database() {
    let data = tempdir().unwrap();
    let missing = format!("sqlite://{}/missing.db", data.path().display());
    let output = run(
        data.path(),
        &[
            "storage",
            "migrate",
            "--from",
            &missing,
            "--to",
            "postgres://fixture:never-print-this@database.example.test/fixture",
        ],
    );
    assert!(!output.status.success());
    let failure = String::from_utf8_lossy(&output.stderr);
    assert!(failure.contains("--confirm"), "{failure}");
    assert!(!failure.contains("never-print-this"));
    assert!(!data.path().join("missing.db").exists());
}

#[cfg(unix)]
#[tokio::test]
async fn split_worker_processes_each_job_once_and_drains_on_sigterm() {
    use std::{net::TcpListener, process::Child, time::Duration};

    use asrv_storage::{IndexItem, ItemKey, ItemScope, PrivacyTier, ProposalQuery};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        time::{sleep, timeout},
    };

    struct Process(Child);
    impl Drop for Process {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    async fn request(listener: &tokio::net::TcpListener) -> (TcpStream, String) {
        timeout(Duration::from_secs(10), async {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                assert!(head.len() < 8192);
                head.push(stream.read_u8().await.unwrap());
            }
            assert!(head.starts_with(b"POST /v1/chat/completions HTTP/1.1\r\n"));
            let length = std::str::from_utf8(&head)
                .unwrap()
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .map(|(_, value)| value.trim().parse::<usize>().unwrap())
                .unwrap();
            let mut body = vec![0; length];
            stream.read_exact(&mut body).await.unwrap();
            (stream, String::from_utf8(body).unwrap())
        })
        .await
        .expect("worker sent a provider request")
    }

    async fn finish(mut stream: TcpStream, stem: &str) {
        let content = json!({"items": [{
            "artifact": {"kind": "summary", "text": format!("Summary for {stem}")},
            "sourceRefs": [stem]
        }]});
        let body = json!({
            "model": "fixture-model",
            "usage": {"prompt_tokens": 5, "completion_tokens": 3},
            "choices": [{"finish_reason": "stop", "message": {"content": content.to_string()}}]
        })
        .to_string();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(reply.as_bytes()).await.unwrap();
    }

    let dir = tempdir().unwrap();
    let storage = SqliteStorageBackend::open(dir.path()).unwrap();
    for stem in ["first", "second"] {
        let body = format!("Fixture content for {stem}");
        storage
            .upsert_items(&[IndexItem {
                key: &ItemKey {
                    scope: ItemScope::Vmem,
                    scope_id: "split-vault".into(),
                    item_id: stem.into(),
                },
                machine_id: "fixture",
                session_id: None,
                content_sha256: &format!("{:x}", Sha256::digest(&body)),
                body: &body,
                privacy_tier: PrivacyTier::Standard,
            }])
            .unwrap();
    }
    let provider = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = provider.local_addr().unwrap();
    fs::write(
        dir.path().join("config.json"),
        json!({
            "activeVmemEnrichment":"fixture",
            "llmProviders":{"fixture":{
                "endpoint":format!("http://{address}/v1"), "model":"fixture-model",
                "version":"1", "onPrem":true, "allowGatewayFallback":false,
                "acceptedResponseModels":["fixture-model"]
            }}
        })
        .to_string(),
    )
    .unwrap();

    let owner_token = dir.path().join("owner.token");
    assert!(
        run(
            dir.path(),
            &["token", "create", "--out", owner_token.to_str().unwrap()]
        )
        .status
        .success()
    );
    let token = fs::read_to_string(owner_token).unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let api = socket.local_addr().unwrap();
    drop(socket);
    let asrv = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_asrv"));
        command.env_clear();
        command
    };
    let data = dir.path().to_str().unwrap();
    let _api = Process(
        asrv()
            .args([
                "serve",
                "--no-worker",
                "--data-dir",
                data,
                "--port",
                &api.port().to_string(),
            ])
            .spawn()
            .unwrap(),
    );
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    timeout(Duration::from_secs(10), async {
        loop {
            if client
                .get(format!("http://{api}/v1/health"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("API-only server became healthy");
    assert!(
        timeout(Duration::from_millis(1200), provider.accept())
            .await
            .is_err(),
        "serve --no-worker dispatched a job"
    );

    let mut worker = Process(asrv().args(["worker", "--data-dir", data]).spawn().unwrap());
    let (first, input) = request(&provider).await;
    assert!(input.contains("Fixture content for first"));
    finish(first, "first").await;
    let (second, input) = request(&provider).await;
    assert!(input.contains("Fixture content for second"));

    let mut rescreen = tokio::spawn(async move {
        client
            .post(format!("http://{api}/v1/index/rescreen"))
            .bearer_auth(token.trim())
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap();
    });
    assert!(
        timeout(Duration::from_millis(250), &mut rescreen)
            .await
            .is_err(),
        "rescreen finished before the in-flight provider request"
    );
    assert!(
        Command::new("/bin/kill")
            .args(["-TERM", &worker.0.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    finish(second, "second").await;
    timeout(Duration::from_secs(10), rescreen)
        .await
        .expect("rescreen completed after dispatch drained")
        .unwrap();

    let exit = timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = worker.0.try_wait().unwrap() {
                break status;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("SIGTERM stopped the worker");
    assert!(exit.success(), "{exit}");
    let query: ProposalQuery =
        serde_json::from_value(json!({"target":"vmem","scope":"split-vault"})).unwrap();
    let proposals = storage.list_proposals(&query).unwrap().items;
    assert_eq!(proposals.len(), 2);
    let jobs = storage.stats().unwrap().jobs;
    assert_eq!(
        (jobs.queued, jobs.leased, jobs.failed, jobs.dead_letter),
        (0, 0, 0, 0)
    );
    assert!(
        timeout(Duration::from_millis(250), provider.accept())
            .await
            .is_err()
    );
}

fn jobs_api_reply(
    expected_request: &'static str,
    status: &'static str,
    body: &str,
) -> (String, std::thread::JoinHandle<()>) {
    api_replies(vec![(expected_request.to_owned(), status, body.to_owned())])
}

fn api_replies(
    replies: Vec<(String, &'static str, String)>,
) -> (String, std::thread::JoinHandle<()>) {
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        time::Duration,
    };

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        for (expected_request, status, body) in replies {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            assert_eq!(line.trim_end(), expected_request);
            let mut length = 0;
            loop {
                line.clear();
                assert_ne!(request.read_line(&mut line).unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap();
                }
            }
            request.read_exact(&mut vec![0; length]).unwrap();
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        }
    });
    (endpoint, server)
}

#[test]
fn adec_dataset_follows_empty_pages_and_validates_before_writing() {
    use serde_json::json;
    let golden = include_str!("fixtures/adec-dataset.jsonl");
    let rows: Vec<Value> = golden
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let base = "/v1/export/adec-dataset?projectId=example%2Fdemo";
    let a = "a".repeat(32);
    let b = "b".repeat(32);
    let export = |status, last: Value| {
        let (endpoint, server) = api_replies(vec![
            (
                format!("GET {base} HTTP/1.1"),
                "200 OK",
                json!({"rows":&rows[..2],"nextCursor":a}).to_string(),
            ),
            (
                format!("GET {base}&cursor={a} HTTP/1.1"),
                "200 OK",
                json!({"rows":[],"nextCursor":b}).to_string(),
            ),
            (
                format!("GET {base}&cursor={b} HTTP/1.1"),
                status,
                last.to_string(),
            ),
        ]);
        let data = tempdir().unwrap();
        let output = run(
            data.path(),
            &[
                "export",
                "adec-dataset",
                "--project",
                "example/demo",
                "--endpoint",
                &endpoint,
            ],
        );
        server.join().unwrap();
        output
    };
    let result = export("200 OK", json!({"rows":&rows[2..],"nextCursor":null}));
    assert!(result.status.success(), "{:?}", result.stderr);
    assert_eq!(result.stdout, golden.as_bytes());
    for invalid in [
        json!({"rows":[rows[1]],"nextCursor":null}),
        json!({"rows":[],"nextCursor":a}),
        json!({"rows":[],"nextCursor":"invalid"}),
        json!({"rows":[]}),
        json!([]),
    ] {
        let refused = export("200 OK", invalid);
        assert!(!refused.status.success());
        assert!(refused.stdout.is_empty());
    }
    let changed = export("409 Conflict", json!({"error":"dataset_changed"}));
    assert!(!changed.status.success() && changed.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&changed.stderr).contains("Restart the export from the first page")
    );
}

#[test]
fn adec_dataset_writes_only_golden_jsonl() {
    let golden = include_str!("fixtures/adec-dataset.jsonl");
    let rows: Vec<Value> = golden
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let export = |rows: &[Value]| {
        let (endpoint, server) = jobs_api_reply(
            "GET /v1/export/adec-dataset?projectId=example%2Fdemo HTTP/1.1",
            "200 OK",
            &serde_json::to_string(rows).unwrap(),
        );
        let data = tempdir().unwrap();
        let output = run(
            data.path(),
            &[
                "export",
                "adec-dataset",
                "--project",
                "example/demo",
                "--endpoint",
                &endpoint,
            ],
        );
        assert!(
            output.status.success()
                || String::from_utf8_lossy(&output.stderr)
                    .contains("invalid or duplicate route outcome"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        server.join().unwrap();
        output
    };
    let result = export(&rows);
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(result.stdout, golden.as_bytes());
    assert!(result.stderr.is_empty());
    let empty = export(&[]);
    assert!(empty.status.success() && empty.stdout.is_empty());
    let mut bad = rows.clone();
    bad[1]["alias"] = "sensitive fixture text".into();
    let refused = export(&bad);
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&refused.stderr).contains("sensitive fixture text"));
    let secret = format!("sk-{}", "x".repeat(26));
    bad[1]["alias"] = secret.clone().into();
    let refused = export(&bad);
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(!String::from_utf8_lossy(&refused.stderr).contains(&secret));
    let duplicate = export(&[rows[0].clone(), rows[0].clone()]);
    assert!(!duplicate.status.success() && duplicate.stdout.is_empty());
}

#[test]
fn jobs_list_shows_error_class_and_reason() {
    let (endpoint, server) = jobs_api_reply(
        "GET /v1/jobs?state=dead_letter&limit=50 HTTP/1.1",
        "200 OK",
        r#"{"jobs":[{"id":42,"kind":"vmem_enrich","attempts":30,"reason":"retry_exhausted","errorClass":"transient"}]}"#,
    );
    let data = tempdir().unwrap();
    let output = run(data.path(), &["jobs", "list", "--endpoint", &endpoint]);
    server.join().unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("retry_exhausted (transient)"), "{stdout}");
}

#[test]
fn jobs_retry_at_the_ceiling_names_a_specific_next_step() {
    let (endpoint, server) = jobs_api_reply(
        "POST /v1/jobs/42/retry HTTP/1.1",
        "409 Conflict",
        r#"{"error":"retry_ceiling_reached"}"#,
    );
    let data = tempdir().unwrap();
    let output = run(
        data.path(),
        &["jobs", "retry", "42", "--endpoint", &endpoint],
    );
    server.join().unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("retry_ceiling_reached"), "{stderr}");
    assert!(stderr.contains("30-attempt ceiling"), "{stderr}");
    assert!(stderr.contains("new note revision"), "{stderr}");
    assert!(!stderr.contains("authentication"), "{stderr}");
}

#[cfg(unix)]
#[test]
fn amem_proposal_export_uses_read_only_lookup_and_reports_withholding() {
    use std::os::unix::fs::PermissionsExt;

    let fixture: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/agent-mem-v0.53.0.json")).unwrap();
    let rows = fixture["entries"].as_array().unwrap();
    let expected = &fixture["publicRow"];
    let entries: Vec<_> = rows
        .iter()
        .map(|row| {
            serde_json::json!({
                "entryId": row["ref"]["id"], "at": row["at"],
            })
        })
        .collect();
    let public = serde_json::json!({
        "id": 1, "target": "amem", "scope": "fixture", "status": "pending",
        "origin": "model-derived", "kind": "contradicts", "privacyTier": "public",
        "producer": expected["producer"], "sourceRefs": expected["sourceRefs"],
        "entryId": entries[0]["entryId"],
        "payload": {"entries": entries, "text": fixture["evidence"]},
    });
    let mut pii = public.clone();
    pii["id"] = 2.into();
    pii["privacyTier"] = "pii".into();
    pii["payload"]["text"] = "Sensitive fixture marker.".into();
    let mut legacy = pii.clone();
    legacy["id"] = 3.into();
    legacy.as_object_mut().unwrap().remove("privacyTier");
    let page = serde_json::json!({"items": [public, pii, legacy]}).to_string();
    let (endpoint, server) = jobs_api_reply(
        "GET /v1/proposals?target=amem&scope=fixture&status=pending&limit=50&afterId=0 HTTP/1.1",
        "200 OK",
        &page,
    );
    let data = tempdir().unwrap();
    let memory = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let amem = bin.path().join("amem");
    let show = rows.iter().map(|row| &row["show"]).collect::<Vec<_>>();
    let mut authored = rows
        .iter()
        .map(|row| row["authored"].to_string())
        .collect::<Vec<_>>();
    authored.push(
        serde_json::json!({
            "schema": "agent-mem.project-read-only-export/v1", "type": "trailer",
            "incomplete": false, "exported": 2, "withheld": 0,
        })
        .to_string(),
    );
    fs::write(memory.path().join("authored"), authored.join("\n")).unwrap();
    fs::write(
        memory.path().join("show"),
        serde_json::to_vec(&show).unwrap(),
    )
    .unwrap();
    fs::write(
        &amem,
        format!(
            r#"#!/bin/sh
case "$*" in
    --version) /bin/echo 'amem 0.53.0' ;;
    'project export fixture --format jsonl --read-only') /bin/cat "$AMEM_HOME/authored" ;;
    'show {} {} --json --read-only') /bin/cat "$AMEM_HOME/show" ;;
    *) exit 9 ;;
esac
"#,
            entries[0]["entryId"].as_str().unwrap(),
            entries[1]["entryId"].as_str().unwrap()
        ),
    )
    .unwrap();
    fs::set_permissions(amem, fs::Permissions::from_mode(0o700)).unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_asrv"))
        .env_clear()
        .env("ASRV_HOME", data.path())
        .env("PATH", bin.path())
        .args([
            "proposals",
            "export",
            "--target",
            "amem",
            "--scope",
            "fixture",
            "--amem-home",
        ])
        .arg(memory.path())
        .args(["--endpoint", &endpoint, "--out", "-"])
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut emitted: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    emitted["proposalId"] = expected["proposalId"].clone();
    assert_eq!(&emitted, expected);
    let receipt: serde_json::Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(receipt["exported"], 1);
    assert_eq!(receipt["refused"], fixture["exportRefusals"]);
}

#[cfg(unix)]
#[test]
fn arev_push_advances_the_cursor_only_after_a_complete_export() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        sync::mpsc,
        time::Duration,
    };

    let data = tempdir().unwrap();
    let fake = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let executable = bin.path().join("arev");
    // A fake agent-review: it logs its arguments and prints a canned export page.
    fs::write(
        &executable,
        format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> '{dir}/args'
if [ "$*" = --version ]; then
    /bin/cat '{dir}/version'
    exit 0
fi
/bin/cat '{dir}/export'
"#,
            dir = fake.path().display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(fake.path().join("version"), "0.20.1\n").unwrap();

    // A fake asrv server: it answers the cursor lookup and records each upload.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (uploads, received) = mpsc::channel::<(String, Value)>();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let target = line.split(' ').nth(1).unwrap().to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                request.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let reply = if target.starts_with("/v1/ingest/arev/cursor") {
                json!({"cursor":"stored-cursor"})
            } else {
                let input: Value = serde_json::from_slice(&bytes).unwrap();
                let uploaded = input["rows"].as_array().unwrap().len();
                uploads.send((target, input)).unwrap();
                json!({"uploaded":uploaded,"deduped":0,"droppedSecret":0,
                    "droppedDenyPath":0,"droppedPii":0,"queuedEmbeddings":0})
            };
            let body = reply.to_string();
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let push = |project: &str| {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", bin.path())
            .env("ASRV_HOME", data.path())
            .args(["push", "--arev", "--arev-project", project])
            .args(["--machine-id", "fixture", "--endpoint", &endpoint, "--json"])
            .output()
            .unwrap()
    };
    let args = || fs::read_to_string(fake.path().join("args")).unwrap();

    // Complete trailer: rows are sent with a cursor move from the stored cursor.
    let page = include_str!("fixtures/arev-v0.20.1-page.jsonl");
    let next =
        serde_json::from_str::<Value>(page.lines().last().unwrap()).unwrap()["nextCursor"].clone();
    fs::write(fake.path().join("export"), page).unwrap();
    let complete = push("github.com/example/demo");
    assert!(complete.status.success(), "{:?}", complete.stderr);
    let report: Value = serde_json::from_slice(&complete.stdout).unwrap();
    assert_eq!(report["arevCursorAdvanced"], true);
    assert_eq!(report["arevGap"], Value::Null);
    assert_eq!(report["uploaded"], 3);
    let (target, upload) = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(target, "/v1/ingest/arev");
    assert_eq!(upload["machineId"], "fixture");
    assert_eq!(upload["projectId"], "github.com/example/demo");
    assert_eq!(
        upload["cursor"],
        json!({"expected":"stored-cursor","next":next})
    );
    assert!(!upload.to_string().contains("\"text\""));
    assert_eq!(
        args(),
        "--version\nexport --to jsonl --project github.com/example/demo --cursor stored-cursor --limit 100\n"
    );

    // Incomplete trailers (skipped rows or unread ledgers) send rows but keep the cursor.
    let skipped = include_str!("fixtures/arev-v0.20.1-skipped.jsonl");
    let unread = page.replace(
        "\"unread\":[],\"incomplete\":false",
        "\"unread\":[\"github.com/example/other\"],\"incomplete\":true",
    );
    for (project, export, gap) in [
        (
            "github.com/example/mixed",
            skipped.to_owned(),
            json!({"incomplete":true,"skipped":1,"unread":[]}),
        ),
        (
            "github.com/example/demo",
            unread,
            json!({"incomplete":true,"skipped":0,"unread":["github.com/example/other"]}),
        ),
    ] {
        fs::write(fake.path().join("export"), export).unwrap();
        let partial = push(project);
        assert!(partial.status.success(), "{:?}", partial.stderr);
        let report: Value = serde_json::from_slice(&partial.stdout).unwrap();
        assert_eq!(report["arevGap"], gap);
        assert_eq!(report["arevCursorAdvanced"], false);
        assert!(String::from_utf8_lossy(&partial.stderr).contains("arev export gap"));
        let (_, upload) = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(upload.get("cursor").is_none(), "{upload}");
    }

    // A text-bearing export is refused before anything is sent.
    fs::write(
        fake.path().join("export"),
        page.replacen(
            "\"path\":\"src/lib.rs\"",
            "\"path\":\"src/lib.rs\",\"text\":\"x\"",
            1,
        ),
    )
    .unwrap();
    assert!(!push("github.com/example/demo").status.success());

    // Only the pinned release is accepted.
    fs::write(fake.path().join("version"), "0.20.0\n").unwrap();
    let old = push("github.com/example/demo");
    assert!(!old.status.success());
    assert!(String::from_utf8_lossy(&old.stderr).contains("0.20.1"));
    assert!(received.try_recv().is_err());
    assert!(!args().contains("--with-text"));
}

#[cfg(unix)]
#[test]
fn ares_push_sends_whole_snapshots_and_keeps_the_cursor_on_gaps() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        sync::{Arc, Mutex, mpsc},
        time::Duration,
    };

    let data = tempdir().unwrap();
    let fake = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let study = tempdir().unwrap();
    let executable = bin.path().join("ares");
    // A fake agent-research: it logs its arguments and prints the canned stream for the
    // cursor it was given.
    fs::write(
        &executable,
        format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> '{dir}/args'
if [ "$*" = 'manifest --json' ]; then
    /bin/cat '{dir}/manifest'
    exit 0
fi
cursor=start
previous=
for argument in "$@"; do
    [ "$previous" = --cursor ] && cursor="$argument"
    previous="$argument"
done
/bin/cat "{dir}/stream-$cursor"
"#,
            dir = fake.path().display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        fake.path().join("manifest"),
        r#"{"v":1,"name":"ares","version":"0.10.0"}"#,
    )
    .unwrap();
    let full = include_str!("fixtures/ares-v0.10.0-full.jsonl");
    let second = include_str!("fixtures/ares-v0.10.0-second.jsonl");
    let unchanged = include_str!("fixtures/ares-v0.10.0-unchanged.jsonl");
    let next = |stream: &str| {
        serde_json::from_str::<Value>(stream.lines().last().unwrap()).unwrap()["nextCursor"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    fs::write(fake.path().join("stream-start"), full).unwrap();
    fs::write(fake.path().join(format!("stream-{}", next(full))), second).unwrap();
    fs::write(
        fake.path().join(format!("stream-{}", next(second))),
        unchanged,
    )
    .unwrap();

    // A fake asrv server that stores the cursor it is told to advance, with the fence.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stored: Arc<Mutex<(Option<String>, i64)>> = Arc::default();
    let server_cursor = Arc::clone(&stored);
    let (uploads, received) = mpsc::channel::<Value>();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let target = line.split(' ').nth(1).unwrap().to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                request.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let reply = if target.starts_with("/v1/ingest/ares/cursor") {
                let current = server_cursor.lock().unwrap();
                let revision = if current.0.is_none() && !target.contains("studyId=") {
                    0
                } else {
                    current.1
                };
                json!({"cursor":current.0,"revision":revision})
            } else if target == "/v1/studies/takeover" {
                let input: Value = serde_json::from_slice(&bytes).unwrap();
                assert_eq!(
                    input,
                    json!({"studyId":"fd755a3f-7f3a-4617-bf88-4cef7affdec6","machineId":"fixture"})
                );
                *server_cursor.lock().unwrap() = (None, 4);
                json!({"studyId":input["studyId"],"previousMachineId":"former","machineId":"fixture","changedAt":10})
            } else {
                let input: Value = serde_json::from_slice(&bytes).unwrap();
                if let Some(cursor) = input.get("cursor") {
                    let mut current = server_cursor.lock().unwrap();
                    assert_eq!(cursor["expected"].as_str(), current.0.as_deref());
                    assert_eq!(cursor["revision"], current.1);
                    current.0 = Some(cursor["next"].as_str().unwrap().to_owned());
                    current.1 += 1;
                }
                let uploaded = input["rows"].as_array().unwrap().len();
                uploads.send(input).unwrap();
                json!({"uploaded":uploaded,"deduped":0,"droppedSecret":0,
                    "droppedDenyPath":0,"droppedPii":0,"queuedEmbeddings":0,"removed":0})
            };
            let body = reply.to_string();
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let push = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", bin.path())
            .env("ASRV_HOME", data.path())
            .arg("push")
            .arg("--ares")
            .arg(study.path())
            .args(["--machine-id", "fixture", "--endpoint", &endpoint, "--json"])
            .args(extra)
            .output()
            .unwrap()
    };

    // The first snapshot, then the second from the stored cursor.
    for (rows, cursor) in [(4, next(full)), (3, next(second))] {
        let output = push(&[]);
        assert!(output.status.success(), "{:?}", output.stderr);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["aresCursorAdvanced"], true);
        assert_eq!(report["aresGap"], Value::Null);
        let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(upload["studyId"], "fd755a3f-7f3a-4617-bf88-4cef7affdec6");
        let source = upload["source"].as_str().unwrap();
        assert!(source.starts_with("ares-dir:") && source.len() == 73);
        assert_eq!(upload["rows"].as_array().unwrap().len(), rows);
        let text = upload.to_string();
        assert!(!text.contains("question") && !text.contains("Does caching help"));
        assert!(!text.contains(&*study.path().to_string_lossy()));
        assert_eq!(stored.lock().unwrap().0.as_deref(), Some(cursor.as_str()));
    }

    // An unchanged study sends nothing.
    let output = push(&[]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["aresUnchanged"], true);
    assert!(received.try_recv().is_err());

    // An incomplete stream or a missing trailer sends nothing and keeps the cursor.
    let truncated: String = second.lines().take(3).map(|l| format!("{l}\n")).collect();
    let incomplete = second.replace("\"incomplete\":false", "\"incomplete\":true");
    for (stream, gap) in [
        (
            incomplete.clone(),
            json!({"incomplete":true,"missingTrailer":false}),
        ),
        (
            incomplete.replace(
                "\"incomplete\":true",
                "\"incomplete\":true,\"unchanged\":true",
            ),
            json!({"incomplete":true,"missingTrailer":false}),
        ),
        (
            incomplete.replace(&next(second), "malformed"),
            json!({"incomplete":true,"missingTrailer":false}),
        ),
        (truncated, json!({"incomplete":true,"missingTrailer":true})),
    ] {
        fs::write(fake.path().join(format!("stream-{}", next(second))), stream).unwrap();
        let output = push(&[]);
        assert!(output.status.success(), "{:?}", output.stderr);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["aresGap"], gap);
        assert_eq!(report["aresUnchanged"], false);
        assert_eq!(report["aresCursorAdvanced"], false);
        assert!(String::from_utf8_lossy(&output.stderr).contains("ares stream gap"));
        assert!(received.try_recv().is_err());
        assert_eq!(
            stored.lock().unwrap().0.as_deref(),
            Some(next(second).as_str())
        );
    }

    // Changing only stream settings leaves the producer cursor unchanged.
    let private = second.replace("\"private\":false", "\"private\":true");
    fs::write(fake.path().join("stream-start"), private).unwrap();
    let output = push(&["--ares-refresh"]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["aresUnchanged"], false);
    assert_eq!(report["aresCursorAdvanced"], false);
    let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(upload["cursor"]["expected"], next(second));
    assert_eq!(upload["cursor"]["next"], next(second));
    let rows = upload["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row["private"] == true));

    assert_eq!(upload["cursor"]["revision"], 2);
    assert_eq!(stored.lock().unwrap().1, 3);

    // A malformed trailer cursor is rejected before posting a snapshot.
    let malformed = second.replace(&next(second), "synthetic invalid cursor");
    fs::write(fake.path().join("stream-start"), malformed).unwrap();
    let output = push(&["--ares-refresh"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("invalid cursor"));
    assert!(!stderr.contains("synthetic invalid cursor"));
    assert!(received.try_recv().is_err());
    assert_eq!(stored.lock().unwrap().1, 3);

    let transfer = Command::new(env!("CARGO_BIN_EXE_asrv"))
        .env_clear()
        .env("ASRV_HOME", data.path())
        .args([
            "study",
            "takeover",
            "--study",
            "fd755a3f-7f3a-4617-bf88-4cef7affdec6",
            "--machine",
            "fixture",
            "--endpoint",
            &endpoint,
            "--json",
        ])
        .output()
        .unwrap();
    assert!(transfer.status.success(), "{:?}", transfer.stderr);
    let audit: Value = serde_json::from_slice(&transfer.stdout).unwrap();
    assert_eq!(audit["previousMachineId"], "former");
    fs::write(fake.path().join("stream-start"), full).unwrap();
    let output = push(&[]);
    assert!(output.status.success(), "{:?}", output.stderr);
    let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(upload["cursor"]["expected"], Value::Null);
    assert_eq!(upload["cursor"]["revision"], 4);
    assert_eq!(upload["rows"].as_array().unwrap().len(), 4);

    // Only the pinned release is accepted, and only the read-only stream is run.
    fs::write(fake.path().join("manifest"), r#"{"version":"0.9.0"}"#).unwrap();
    let old = push(&[]);
    assert!(!old.status.success());
    assert!(String::from_utf8_lossy(&old.stderr).contains("0.10.0"));
    let args = fs::read_to_string(fake.path().join("args")).unwrap();
    assert!(args.lines().all(|line| line == "manifest --json"
        || (line.starts_with("study stream ") && line.contains("--format jsonl --read-only"))));
}

#[cfg(unix)]
#[test]
fn adec_push_resumes_across_month_files_and_advances_past_skipped_lines() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        sync::{Arc, Mutex, mpsc},
        time::Duration,
    };

    let data = tempdir().unwrap();
    let fake = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let executable = bin.path().join("adec");
    // A fake agent-decide: it logs its arguments and prints the canned export for the
    // cursor it was given, so each run resumes where the stored cursor points.
    fs::write(
        &executable,
        format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> '{dir}/args'
if [ "$*" = 'manifest --json' ]; then
    /bin/cat '{dir}/manifest'
    exit 0
fi
cursor=start
previous=
for argument in "$@"; do
    [ "$previous" = --cursor ] && cursor="$argument"
    previous="$argument"
done
/bin/cat "{dir}/export-$cursor"
"#,
            dir = fake.path().display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        fake.path().join("manifest"),
        r#"{"name":"@staix/agent-decide","version":"0.3.1"}"#,
    )
    .unwrap();
    let first = include_str!("fixtures/adec-v0.3.1-first.jsonl");
    let resume = include_str!("fixtures/adec-v0.3.1-resume.jsonl");
    let torn = include_str!("fixtures/adec-v0.3.1-torn.jsonl");
    let next = |export: &str| {
        serde_json::from_str::<Value>(export.lines().last().unwrap()).unwrap()["nextCursor"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    fs::write(fake.path().join("export-start"), first).unwrap();
    fs::write(fake.path().join(format!("export-{}", next(first))), resume).unwrap();
    fs::write(fake.path().join(format!("export-{}", next(resume))), torn).unwrap();

    // A fake asrv server that stores the cursor it is told to advance, with the fence.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stored: Arc<Mutex<Option<String>>> = Arc::default();
    let server_cursor = Arc::clone(&stored);
    let (uploads, received) = mpsc::channel::<Value>();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let target = line.split(' ').nth(1).unwrap().to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                request.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let reply = if target.starts_with("/v1/ingest/adec/cursor") {
                json!({"cursor":*server_cursor.lock().unwrap()})
            } else {
                let input: Value = serde_json::from_slice(&bytes).unwrap();
                if let Some(cursor) = input.get("cursor") {
                    let mut current = server_cursor.lock().unwrap();
                    assert_eq!(cursor["expected"].as_str(), current.as_deref());
                    *current = Some(cursor["next"].as_str().unwrap().to_owned());
                }
                let uploaded = input["rows"].as_array().unwrap().len();
                uploads.send(input).unwrap();
                json!({"uploaded":uploaded,"deduped":0,"droppedSecret":0,
                    "droppedDenyPath":0,"droppedPii":0,"queuedEmbeddings":0})
            };
            let body = reply.to_string();
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let push = || {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", bin.path())
            .env("ASRV_HOME", data.path())
            .args(["push", "--adec", "--adec-project", "example/demo"])
            .args(["--machine-id", "fixture", "--endpoint", &endpoint, "--json"])
            .output()
            .unwrap()
    };

    // November file, then the December file from the stored cursor.
    for (rows, cursor) in [(2, next(first)), (1, next(resume))] {
        let output = push();
        assert!(output.status.success(), "{:?}", output.stderr);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["adecCursorAdvanced"], true);
        assert_eq!(report["adecGap"], Value::Null);
        let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(upload["machineId"], "fixture");
        assert_eq!(upload["projectId"], "example/demo");
        assert_eq!(upload["rows"].as_array().unwrap().len(), rows);
        assert_eq!(stored.lock().unwrap().as_deref(), Some(cursor.as_str()));
    }
    let rows: Vec<Value> = received.try_iter().collect();
    assert!(rows.is_empty());

    // A trailing unterminated line is a gap, but nextCursor stops before it: the
    // cursor move is still sent and the stored cursor does not change.
    let gap = push();
    assert!(gap.status.success(), "{:?}", gap.stderr);
    let report: Value = serde_json::from_slice(&gap.stdout).unwrap();
    assert_eq!(
        report["adecGap"],
        json!({"incomplete":true,"tornLines":1,"invalidRows":0})
    );
    assert_eq!(report["adecCursorAdvanced"], false);
    assert!(String::from_utf8_lossy(&gap.stderr).contains("adec export gap"));
    let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(upload["cursor"]["next"], next(resume));
    assert_eq!(
        stored.lock().unwrap().as_deref(),
        Some(next(resume).as_str())
    );

    // Invalid rows and committed torn lines are permanent upstream: the export moves past
    // them, so the cursor advances and the gap is still reported.
    let invalid = include_str!("fixtures/adec-v0.3.1-invalid.jsonl");
    fs::write(
        fake.path().join(format!("export-{}", next(resume))),
        invalid,
    )
    .unwrap();
    let skipped = push();
    assert!(skipped.status.success(), "{:?}", skipped.stderr);
    let report: Value = serde_json::from_slice(&skipped.stdout).unwrap();
    assert_eq!(
        report["adecGap"],
        json!({"incomplete":true,"tornLines":0,"invalidRows":2})
    );
    assert_eq!(report["adecCursorAdvanced"], true);
    received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        stored.lock().unwrap().as_deref(),
        Some(next(invalid).as_str())
    );

    // Only the pinned release is accepted, and nothing is read before the gate.
    fs::write(fake.path().join("manifest"), r#"{"version":"0.3.0"}"#).unwrap();
    let old = push();
    assert!(!old.status.success());
    assert!(String::from_utf8_lossy(&old.stderr).contains("0.3.1"));
    let args = fs::read_to_string(fake.path().join("args")).unwrap();
    assert!(
        args.lines()
            .all(|line| line == "manifest --json"
                || line.starts_with("shadow export --format jsonl"))
    );
}

#[test]
fn capture_session_and_ares_are_mutually_exclusive() {
    for flags in [
        ["--capture-session", "fixture", "--ares", "study"],
        ["--ares", "study", "--capture-session", "fixture"],
    ] {
        let home = tempdir().unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("ASRV_HOME", home.path())
            .args([
                "push",
                "--amem-home",
                "fixture",
                "--amem-project",
                "fixture",
                "--machine-id",
                "fixture",
            ])
            .args(flags)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("cannot be used with"), "{stderr}");
        assert!(stderr.contains("--capture-session"), "{stderr}");
        assert!(stderr.contains("--ares"), "{stderr}");
    }
}

#[cfg(unix)]
#[test]
fn collectors_refuse_screened_envelopes_before_connecting() {
    use std::{io::ErrorKind, net::TcpListener, os::unix::fs::PermissionsExt};

    const PROJECT: &str = "example.test/team/repo";
    const STUDY: &str = "fd755a3f-7f3a-4617-bf88-4cef7affdec6";

    let data = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let study = tempdir().unwrap();
    let stream = data.path().join("study.jsonl");
    fs::write(&stream, include_str!("fixtures/ares-v0.10.0-full.jsonl")).unwrap();
    let ares = bin.path().join("ares");
    fs::write(
        &ares,
        r#"#!/bin/sh
case "$1" in
    manifest) printf '%s\n' '{"version":"0.10.0"}' ;;
    study) /bin/cat "$TEST_ARES_STREAM" ;;
    *) exit 1 ;;
esac
"#,
    )
    .unwrap();
    fs::set_permissions(&ares, fs::Permissions::from_mode(0o700)).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let policy = data.path().join("policy.json");
    let cases = [
        (
            vec![
                "--amem-home",
                ".",
                "--amem-project",
                PROJECT,
                "--capture-session",
                "1234567890abcdef",
            ],
            PROJECT,
        ),
        (vec!["--arev", "--arev-project", PROJECT], PROJECT),
        (vec!["--adec", "--adec-project", PROJECT], PROJECT),
        (vec!["--ares", study.path().to_str().unwrap()], STUDY),
    ];

    for (args, matched) in cases {
        for field in ["piiPatterns", "denyPaths"] {
            fs::write(&policy, serde_json::json!({ field: [matched] }).to_string()).unwrap();
            let output = Command::new(env!("CARGO_BIN_EXE_asrv"))
                .env_clear()
                .env("ASRV_HOME", data.path())
                .env("PATH", bin.path())
                .env("TEST_ARES_STREAM", &stream)
                .args([
                    "push",
                    "--machine-id",
                    "fixture",
                    "--endpoint",
                    &endpoint,
                    "--policy-file",
                ])
                .arg(&policy)
                .args(&args)
                .output()
                .unwrap();
            assert!(!output.status.success());
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                stderr.contains("envelope attribution matched the screening policy"),
                "{stderr}"
            );
            assert!(
                stderr.contains("Rename the attribution key or adjust the screening policy"),
                "{stderr}"
            );
            assert!(!stderr.contains(matched), "{stderr}");
            assert!(output.stdout.is_empty());
            assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        }
    }
}

#[cfg(unix)]
#[test]
fn collector_identifiers_allow_path_like_suffixes_and_refuse_sensitive_values() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, ErrorKind, Read, Write},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        sync::mpsc,
        time::Duration,
    };

    let root = tempdir().unwrap();
    let export = root.path().join("export");
    for (command, version) in [
        ("amem", "amem 0.52.0"),
        ("arev", "0.20.1"),
        (
            "adec",
            r#"{"name":"@staix/agent-decide","version":"0.3.1"}"#,
        ),
    ] {
        let program = root.path().join(command);
        fs::write(
            &program,
            format!(
                "#!/bin/sh\ncase \"$1\" in\n--version|manifest) printf '%s\\n' '{version}' ;;\n*) /bin/cat '{}' ;;\nesac\n",
                export.display(),
            ),
        )
        .unwrap();
        fs::set_permissions(program, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", root.path())
            .env("ASRV_HOME", root.path())
            .args(["push", "--endpoint", &endpoint, "--json"])
            .args(args)
            .output()
            .unwrap()
    };

    listener.set_nonblocking(true).unwrap();
    for identifier in ["sk-xxxxxxxxxxxxxxxxxxxxxxxx", "person@example.test"] {
        let output = run(&[
            "--arev",
            "--arev-project",
            identifier,
            "--machine-id",
            "fixture",
        ]);
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("envelope attribution matched the screening policy"),
            "{stderr}"
        );
        assert!(!stderr.contains(identifier));
        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }
    listener.set_nonblocking(false).unwrap();

    let (send, received) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let target = line.split_whitespace().nth(1).unwrap().to_owned();
            let mut length = 0;
            loop {
                line.clear();
                if request.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                    break;
                }
                if let Some((name, value)) = line.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let reply = if target.contains("/cursor?") {
                json!({"cursor":null})
            } else {
                let body: Value = serde_json::from_slice(&bytes).unwrap();
                let count = body["rows"].as_array().unwrap().len();
                if send.send((target, body)).is_err() {
                    break;
                }
                json!({"uploaded":count,"deduped":0,"droppedSecret":0,"droppedDenyPath":0,
                    "droppedPii":0,"queuedEmbeddings":0})
            };
            let body = reply.to_string();
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
        }
    });

    for project in ["github.com/acme/credentials", "github.com/acme/demo.key"] {
        let capture = include_str!("fixtures/agent-mem-v0.52.0-capture.jsonl");
        let capture = capture
            .lines()
            .map(|line| {
                let mut row: Value = serde_json::from_str(line).unwrap();
                if row["type"] == "capture" {
                    row["project"] = json!(project);
                    let mut authored = row.as_object().unwrap().clone();
                    for key in ["schema", "type", "rowId", "contentHash"] {
                        authored.remove(key);
                    }
                    row["contentHash"] = json!(asrv_server::ingest::amem_hash(&authored, true));
                }
                format!("{row}\n")
            })
            .collect::<String>();
        let arev = include_str!("fixtures/arev-v0.20.1-page.jsonl")
            .replace("github.com/example/demo", project);
        let adec = include_str!("fixtures/adec-v0.3.1-first.jsonl");
        let home = root.path().to_str().unwrap();
        for (args, fixture, route, field, count) in [
            (
                vec![
                    "--amem-home",
                    home,
                    "--amem-project",
                    project,
                    "--capture-session",
                    "1234567890abcdef",
                ],
                capture.as_str(),
                "/v1/ingest/amem/capture",
                "project",
                2,
            ),
            (
                vec![
                    "--arev",
                    "--arev-project",
                    project,
                    "--machine-id",
                    "fixture",
                ],
                arev.as_str(),
                "/v1/ingest/arev",
                "projectId",
                3,
            ),
            (
                vec![
                    "--adec",
                    "--adec-project",
                    project,
                    "--machine-id",
                    "fixture",
                ],
                adec,
                "/v1/ingest/adec",
                "projectId",
                2,
            ),
        ] {
            fs::write(&export, fixture).unwrap();
            let output = run(&args);
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let (target, body) = received.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(target, route);
            assert_eq!(body[field], project);
            assert_eq!(body["rows"].as_array().unwrap().len(), count);
        }
    }
}

#[cfg(unix)]
#[test]
fn ahub_push_reads_the_export_in_the_project_and_moves_the_cursor_only_past_lost_ranges() {
    use serde_json::json;
    use std::{
        io::{BufRead, BufReader, Read, Write},
        net::TcpListener,
        os::unix::fs::PermissionsExt,
        sync::{Arc, Mutex, mpsc},
        time::Duration,
    };

    let data = tempdir().unwrap();
    let fake = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let project = tempdir().unwrap();
    let executable = bin.path().join("ahub");
    // A fake agent-hub: it logs its working directory and arguments, and prints the
    // canned export page for the cursor it was given, with that page's exit code.
    fs::write(
        &executable,
        format!(
            r#"#!/bin/sh
printf '%s|%s\n' "$PWD" "$*" >> '{dir}/args'
if [ "$*" = '--version' ]; then
    /bin/cat '{dir}/version'
    exit 0
fi
cursor=start
previous=
for argument in "$@"; do
    [ "$previous" = --cursor ] && cursor="$argument"
    previous="$argument"
done
/bin/cat "{dir}/export-$cursor"
code=0
[ -f "{dir}/code-$cursor" ] && code=$(/bin/cat "{dir}/code-$cursor")
exit $code
"#,
            dir = fake.path().display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(fake.path().join("version"), "0.58.0\n").unwrap();
    let page = include_str!("fixtures/ahub-v0.58.0-page.jsonl");
    let rotated = include_str!("fixtures/ahub-v0.58.0-rotated.jsonl");
    let waiting = include_str!("fixtures/ahub-v0.58.0-no-identity.jsonl");
    let next = |export: &str| {
        serde_json::from_str::<Value>(export.lines().last().unwrap()).unwrap()["nextCursor"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    fs::write(fake.path().join("export-start"), page).unwrap();
    fs::write(fake.path().join(format!("export-{}", next(page))), rotated).unwrap();
    fs::write(
        fake.path().join(format!("export-{}", next(rotated))),
        waiting,
    )
    .unwrap();
    fs::write(fake.path().join(format!("code-{}", next(rotated))), "75").unwrap();

    // A fake asrv server that stores the cursor it is told to advance, with the fence.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let stored: Arc<Mutex<Option<String>>> = Arc::default();
    let server_cursor = Arc::clone(&stored);
    let (uploads, received) = mpsc::channel::<Value>();
    std::thread::spawn(move || {
        let mut refuse_tail_once = true;
        for stream in listener.incoming() {
            let mut stream = stream.unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = BufReader::new(&mut stream);
            let mut line = String::new();
            request.read_line(&mut line).unwrap();
            let target = line.split(' ').nth(1).unwrap().to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                request.read_line(&mut header).unwrap();
                if header == "\r\n" || header.is_empty() {
                    break;
                }
                if let Some((name, value)) = header.split_once(':')
                    && name.eq_ignore_ascii_case("content-length")
                {
                    length = value.trim().parse().unwrap();
                }
            }
            let mut bytes = vec![0; length];
            request.read_exact(&mut bytes).unwrap();
            let reply = if target.starts_with("/v1/ingest/ahub/cursor") {
                assert!(
                    target.contains("projectId=local%3A0123456789abcdef"),
                    "{target}"
                );
                json!({"cursor":*server_cursor.lock().unwrap()})
            } else {
                let input: Value = serde_json::from_slice(&bytes).unwrap();
                if refuse_tail_once && input["cursor"]["expected"] == "middle" {
                    refuse_tail_once = false;
                    let body = json!({
                        "error": "invalid_ahub_bundle",
                        "cause": asrv_server::ingest::AhubBundle::RECEIPT_SCREENED_CAUSE,
                        "next": "untrusted-server-detail"
                    })
                    .to_string();
                    write!(stream,"HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
                    continue;
                }
                if let Some(cursor) = input.get("cursor") {
                    let mut current = server_cursor.lock().unwrap();
                    assert_eq!(cursor["expected"].as_str(), current.as_deref());
                    *current = Some(cursor["next"].as_str().unwrap().to_owned());
                }
                let uploaded = input["rows"].as_array().unwrap().len();
                uploads.send(input).unwrap();
                json!({"uploaded":uploaded,"deduped":0,"droppedSecret":0,
                    "droppedDenyPath":0,"droppedPii":0,"queuedEmbeddings":0})
            };
            let body = reply.to_string();
            write!(stream,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).unwrap();
        }
    });
    let push = || {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", bin.path())
            .env("ASRV_HOME", data.path())
            .args(["push", "--ahub"])
            .arg(project.path())
            .args(["--machine-id", "fixture", "--endpoint", &endpoint, "--json"])
            .output()
            .unwrap()
    };

    // The first page names the project; its rows carry machine, project, epoch and hash.
    let output = push();
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ahubProjectId"], "local:0123456789abcdef");
    assert_eq!(report["ahubCursorAdvanced"], true);
    assert_eq!(report["ahubGap"], Value::Null);
    let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(upload["machineId"], "fixture");
    assert_eq!(upload["rows"].as_array().unwrap().len(), 4);
    assert_eq!(upload["rows"][0]["epoch"].as_str().unwrap().len(), 32);
    assert!(upload.get("losses").is_none());
    assert_eq!(stored.lock().unwrap().as_deref(), Some(next(page).as_str()));

    // A rotated range is gone upstream: rows after it are sent and the cursor moves past.
    let output = push();
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ahubGap"], json!({"reason":"rotated","kept":false}));
    assert_eq!(report["ahubCursorAdvanced"], true);
    assert!(String::from_utf8_lossy(&output.stderr).contains("ahub export gap"));
    let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(
        upload["losses"],
        json!([{"epoch":upload["rows"][0]["epoch"], "from":176, "to":613}])
    );
    assert_eq!(upload["rows"].as_array().unwrap().len(), 2);
    assert_eq!(
        stored.lock().unwrap().as_deref(),
        Some(next(rotated).as_str())
    );

    // A log without identity yet (exit 75) sends nothing and keeps the cursor.
    let output = push();
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        report["ahubGap"],
        json!({"reason":"no-identity","kept":true})
    );
    assert_eq!(report["ahubCursorAdvanced"], false);
    assert!(received.try_iter().next().is_none());
    assert_eq!(
        stored.lock().unwrap().as_deref(),
        Some(next(rotated).as_str())
    );

    // A replacement can race discovery. Without a retained row we cannot
    // attribute the unparsed range to the new log yet.
    let start = next(rotated);
    fs::remove_file(fake.path().join(format!("code-{start}"))).unwrap();
    let replaced = json!({
        "type":"trailer","schema":"agent-hub.events-export/v1","exported":0,
        "nextCursor":"uncommitted","complete":false,"reason":"replaced",
        "gap":{"epoch":upload["rows"][0]["epoch"],"from":767},
        "unparsed":{"count":1,"from":0,"to":40}
    });
    fs::write(
        fake.path().join(format!("export-{start}")),
        replaced.to_string(),
    )
    .unwrap();
    let blocked = push();
    assert!(!blocked.status.success());
    let message = String::from_utf8_lossy(&blocked.stderr);
    assert!(
        message.contains("cursor was kept") && message.contains("next parseable event"),
        "{message}"
    );
    assert!(!message.contains("Install agent-hub"));
    assert!(received.try_recv().is_err());
    assert_eq!(stored.lock().unwrap().as_deref(), Some(start.as_str()));

    // v0.65.0: a page of maximum-size snapshots fits the request bound. A
    // refused next page must resume at the first page's exact trailer cursor.
    fs::write(fake.path().join("version"), "0.65.0\n").unwrap();
    let mut row: Value = serde_json::from_str(
        include_str!("fixtures/ahub-v0.65.0-skill.jsonl")
            .lines()
            .nth(2)
            .unwrap(),
    )
    .unwrap();
    let inventory: Vec<_> = (0..128).map(|i| format!("{i:064x}")).collect();
    row["skillsAvailable"] = json!(inventory);
    row["skillsRead"] = json!(
        inventory
            .iter()
            .map(|id| json!({"id":id,"sha256":"a".repeat(64)}))
            .collect::<Vec<_>>()
    );
    row["skillsAvailableCount"] = json!(128);
    row["skillsReadCount"] = json!(128);
    row["skillsReadRatio"] = json!(1);
    let mut full = String::new();
    for offset in 0..128 {
        row["offset"] = json!(offset);
        full.push_str(&row.to_string());
        full.push('\n');
    }
    full.push_str(r#"{"type":"trailer","schema":"agent-hub.events-export/v1","exported":128,"nextCursor":"middle","complete":true}"#);
    fs::write(fake.path().join(format!("export-{start}")), full).unwrap();
    let tail = include_str!("fixtures/ahub-v0.65.0-spec.jsonl");
    let bad = tail.replacen(
        "\"specsRead\":[]",
        "\"specsRead\":[\"identifying-detail\"]",
        1,
    );
    fs::write(fake.path().join("export-middle"), bad).unwrap();
    let refused = push();
    assert!(!refused.status.success());
    let message = String::from_utf8_lossy(&refused.stderr);
    assert!(message.contains("invalid ahub events export"), "{message}");
    assert!(!message.contains("identifying-detail"));
    let first = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(first["rows"].as_array().unwrap().len(), 128);
    assert_eq!(first["rows"][127], row);
    assert!(serde_json::to_vec(&first).unwrap().len() < asrv_server::ingest::MAX_INGEST_BYTES);
    assert_eq!(stored.lock().unwrap().as_deref(), Some("middle"));
    assert!(received.try_recv().is_err());
    fs::write(fake.path().join("export-middle"), tail).unwrap();
    let screened = push();
    assert!(!screened.status.success());
    let message = String::from_utf8_lossy(&screened.stderr);
    assert!(message.contains("server's config.json"), "{message}");
    assert!(!message.contains("untrusted-server-detail"));
    assert_eq!(stored.lock().unwrap().as_deref(), Some("middle"));
    let resumed = push();
    assert!(resumed.status.success(), "{:?}", resumed.stderr);
    let last = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(last["cursor"]["expected"], "middle");
    assert_eq!(last["rows"].as_array().unwrap().len(), 7);
    assert_eq!(stored.lock().unwrap().as_deref(), Some(next(tail).as_str()));
    assert!(
        fs::read_to_string(fake.path().join("args"))
            .unwrap()
            .contains("--cursor middle --limit 128")
    );

    // Even an entirely screened page reports task offsets, never the dropped
    // contents. An unrelated screened turn does not create a task loss.
    let mut task: Value = serde_json::from_str(page.lines().next().unwrap()).unwrap();
    task["turnId"] = json!("TOKEN = fixture-secret-value");
    let mut turn: Value = serde_json::from_str(page.lines().nth(1).unwrap()).unwrap();
    turn["turnId"] = task["turnId"].clone();
    let trailer = json!({"type":"trailer","schema":"agent-hub.events-export/v1",
        "exported":2,"nextCursor":"after-screening","complete":true});
    fs::write(
        fake.path().join(format!("export-{}", next(tail))),
        format!("{task}\n{turn}\n{trailer}\n"),
    )
    .unwrap();
    let output = push();
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["droppedSecret"], 2);
    let upload = received.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(upload["rows"], json!([]));
    assert_eq!(
        upload["losses"],
        json!([{"epoch":task["epoch"],"from":0,"to":1}])
    );
    assert!(!upload.to_string().contains("fixture-secret-value"));
    assert_eq!(stored.lock().unwrap().as_deref(), Some("after-screening"));

    // A refusal (person-only export asked from an agent session) fails the push.
    fs::write(fake.path().join("export-start"), "").unwrap();
    fs::write(fake.path().join("code-start"), "1").unwrap();
    let refused = push();
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("as the person"));

    // Releases before the export are refused before any export runs.
    fs::write(fake.path().join("version"), "0.57.0\n").unwrap();
    let old = push();
    assert!(!old.status.success());
    assert!(String::from_utf8_lossy(&old.stderr).contains("0.58.0"));

    // Every call ran in the project directory with the read-only export form, and the
    // project directory was left untouched.
    let dir = fs::canonicalize(project.path()).unwrap();
    let args = fs::read_to_string(fake.path().join("args")).unwrap();
    for line in args.lines() {
        let (cwd, args) = line.split_once('|').unwrap();
        assert_eq!(fs::canonicalize(cwd).unwrap(), dir);
        assert!(args == "--version" || args.starts_with("export --format jsonl --read-only"));
    }
    assert_eq!(fs::read_dir(project.path()).unwrap().count(), 0);
}

#[cfg(unix)]
#[test]
fn ahub_v065_dry_run_screens_receipts_and_preserves_both_mixed_pages() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempdir().unwrap();
    let dir = root.path();
    let stub = dir.join("ahub");
    fs::write(
        &stub,
        "#!/bin/sh\nif [ \"$1\" = --version ]; then echo 0.65.0; else /bin/cat page; fi\n",
    )
    .unwrap();
    fs::set_permissions(stub, fs::Permissions::from_mode(0o700)).unwrap();
    let policy = dir.join("policy.json");
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_asrv"))
            .env_clear()
            .env("PATH", dir)
            .env("ASRV_HOME", dir)
            .args(["push", "--ahub"])
            .arg(dir)
            .args([
                "--machine-id",
                "fixture",
                "--dry-run",
                "--json",
                "--policy-file",
            ])
            .arg(&policy)
            .output()
            .unwrap()
    };
    for (page, count, field) in [
        (
            include_str!("fixtures/ahub-v0.65.0-skill.jsonl"),
            8,
            "skillsRead",
        ),
        (
            include_str!("fixtures/ahub-v0.65.0-spec.jsonl"),
            7,
            "specsRead",
        ),
        (
            include_str!("fixtures/ahub-v0.66.0-spec.jsonl"),
            7,
            "specsRead",
        ),
        (
            include_str!("fixtures/ahub-specs-freshness-page.jsonl"),
            6,
            "specsRead",
        ),
    ] {
        fs::write(dir.join("page"), page).unwrap();
        fs::write(&policy, "{}").unwrap();
        let output = run();
        assert!(output.status.success(), "{:?}", output.stderr);
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["candidates"], count);
        assert_eq!(report["ahubCursorAdvanced"], false);
        let read: Value = serde_json::from_str(page.lines().nth(3).unwrap()).unwrap();
        let digest = read[field][0]["sha256"].as_str().unwrap();
        fs::write(
            &policy,
            serde_json::json!({"piiPatterns":[digest]}).to_string(),
        )
        .unwrap();
        let blocked = run();
        assert!(!blocked.status.success());
        let message = String::from_utf8_lossy(&blocked.stderr);
        assert!(message.contains("receipt failed screening"), "{message}");
        for hint in [
            "--policy-file",
            "denyPaths",
            "piiPatterns",
            "cursor was kept",
            "resume",
        ] {
            assert!(message.contains(hint), "{message}");
        }
        assert!(!message.contains("Install agent-hub"));
        assert!(!message.contains(digest));
        assert!(blocked.stdout.is_empty());
    }
}

#[cfg(unix)]
#[test]
fn ahub_discovery_follows_the_cursor_past_a_row_free_unparsed_page() {
    use std::os::unix::fs::PermissionsExt;

    let data = tempdir().unwrap();
    let fake = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let project = tempdir().unwrap();
    let executable = bin.path().join("ahub");
    fs::write(
        &executable,
        format!(
            r#"#!/bin/sh
printf '%s\n' "$*" >> '{dir}/args'
[ "$*" = '--version' ] && {{ echo 0.58.0; exit 0; }}
cursor=start
previous=
for argument in "$@"; do
    [ "$previous" = --cursor ] && cursor="$argument"
    previous="$argument"
done
/bin/cat "{dir}/export-$cursor"
"#,
            dir = fake.path().display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    // The log starts with a lost, unparsed range that fills the first page with no row.
    let unparsed = include_str!("fixtures/ahub-v0.58.0-unparsed.jsonl");
    let page = include_str!("fixtures/ahub-v0.58.0-page.jsonl");
    let next =
        serde_json::from_str::<Value>(unparsed.lines().last().unwrap()).unwrap()["nextCursor"]
            .as_str()
            .unwrap()
            .to_owned();
    fs::write(fake.path().join("export-start"), unparsed).unwrap();
    fs::write(fake.path().join(format!("export-{next}")), page).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_asrv"))
        .env_clear()
        .env("PATH", bin.path())
        .env("ASRV_HOME", data.path())
        .args(["push", "--ahub"])
        .arg(project.path())
        .args(["--machine-id", "fixture", "--dry-run", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ahubProjectId"], "local:0123456789abcdef");
    assert_eq!(report["candidates"], 4);
    let args = fs::read_to_string(fake.path().join("args")).unwrap();
    assert!(args.contains(&format!("--cursor {next}")));
    assert!(
        args.lines().all(
            |line| line == "--version" || line.starts_with("export --format jsonl --read-only")
        )
    );
}

#[cfg(unix)]
#[test]
fn ahub_push_of_a_new_project_with_an_empty_log_succeeds_with_no_candidates() {
    use std::os::unix::fs::PermissionsExt;

    let data = tempdir().unwrap();
    let fake = tempdir().unwrap();
    let bin = tempdir().unwrap();
    let project = tempdir().unwrap();
    let executable = bin.path().join("ahub");
    fs::write(
        &executable,
        format!(
            "#!/bin/sh\n[ \"$*\" = '--version' ] && {{ echo 0.58.0; exit 0; }}\n/bin/cat '{}'\n",
            fake.path().join("empty").display()
        ),
    )
    .unwrap();
    fs::set_permissions(&executable, fs::Permissions::from_mode(0o700)).unwrap();
    fs::write(
        fake.path().join("empty"),
        include_str!("fixtures/ahub-v0.58.0-empty.jsonl"),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_asrv"))
        .env_clear()
        .env("PATH", bin.path())
        .env("ASRV_HOME", data.path())
        .args(["push", "--ahub"])
        .arg(project.path())
        .args(["--machine-id", "fixture", "--dry-run", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{:?}", output.stderr);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["candidates"], 0);
    assert_eq!(report["ahubGap"], Value::Null);
    assert_eq!(report["ahubCursorAdvanced"], false);
}

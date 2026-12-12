use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    process::{Command, Stdio},
    time::Duration,
};

use serde_json::{Value, json};

fn cli(home: &std::path::Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_asrv"));
    command.env_clear().env("HOME", home).env("ASRV_HOME", home);
    command
}

#[test]
fn manifest_validates_and_setup_is_print_only() {
    let home = tempfile::tempdir().unwrap();
    let manifest = cli(home.path())
        .args(["manifest", "--json"])
        .output()
        .unwrap();
    assert!(manifest.status.success());
    let manifest: Value = serde_json::from_slice(&manifest.stdout).unwrap();
    // STAIxBWLB/agent-suite v0.1.15 (91e39ace36892b8bf4614866896498f64505b792).
    let schema: Value = serde_json::from_str(include_str!(
        "fixtures/agent-suite-v0.1.15-tool-manifest.schema.json"
    ))
    .unwrap();
    jsonschema::validator_for(&schema)
        .unwrap()
        .validate(&manifest)
        .unwrap();
    assert_eq!(manifest["mcp"]["server"], "asrv");
    assert_eq!(
        manifest["consolePlugin"],
        json!({"path":"console/plugin.ts","api":1})
    );
    assert_eq!(
        manifest["skills"],
        json!([{"name":"asrv","path":"skills/asrv"}])
    );
    let setup = cli(home.path()).args(["setup", "--json"]).output().unwrap();
    assert!(setup.status.success());
    let setup: Value = serde_json::from_slice(&setup.stdout).unwrap();
    assert_eq!(
        setup["mcpServers"]["asrv"],
        json!({"command":"asrv","args":["mcp"]})
    );
    assert_eq!(setup["syncCommand"], "asuite sync --tools asrv");
    assert_eq!(fs::read_dir(home.path()).unwrap().count(), 0);
}

#[test]
fn mcp_stdio() {
    let home = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = std::thread::spawn(move || {
        for expected in [
            "GET /v1/status",
            "POST /v1/search",
            "GET /v1/lineage?ref=fixture%2Frepo%231",
            "GET /v1/proposals?target=amem&scope=fixture%2Frepo&status=pending&limit=20&afterId=0",
            "POST /v1/proposals/7/ack",
        ] {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut reader = BufReader::new(&mut stream);
            let mut first = String::new();
            reader.read_line(&mut first).unwrap();
            assert_eq!(first.trim_end(), format!("{expected} HTTP/1.1"));
            loop {
                let mut header = String::new();
                assert!(reader.read_line(&mut header).unwrap() > 0);
                if header == "\r\n" {
                    break;
                }
            }
            stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}").unwrap();
        }
    });

    let mut child = cli(home.path())
        .args(["mcp", "--endpoint", &endpoint])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut messages = vec![
        json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}
        }}),
        json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
        json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    ];
    for (i, (tool, args)) in [
        ("asrv_status", json!({})),
        ("asrv_search", json!({"query":"fixture","mode":"lexical"})),
        ("asrv_lineage", json!({"ref":"fixture/repo#1"})),
        (
            "asrv_proposals_list",
            json!({"target":"amem","scope":"fixture/repo"}),
        ),
        (
            "asrv_proposal_ack",
            json!({"id":7,"status":"rejected","localReceiptId":"fixture"}),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        messages.push(json!({"jsonrpc":"2.0","id":i+3,"method":"tools/call","params":{"name":tool,"arguments":args}}));
    }
    for message in messages {
        writeln!(input, "{message}").unwrap();
    }
    drop(input);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let replies: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 7);
    assert_eq!(replies[0]["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(
        replies[0]["result"]["capabilities"]["tools"]["listChanged"],
        false
    );
    let tools = replies[1]["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 5);
    for tool in tools {
        assert_eq!(
            tool["annotations"]["readOnlyHint"],
            tool["name"] != "asrv_proposal_ack"
        );
    }
    for reply in &replies[2..] {
        assert_eq!(reply["result"]["isError"], false, "{reply}");
        assert_eq!(reply["result"]["content"][0]["text"], "{\"ok\":true}");
    }
    server.join().unwrap();
}

#[test]
fn oversized_line_is_drained_and_ping_still_answers() {
    let home = tempfile::tempdir().unwrap();
    let mut child = cli(home.path())
        .arg("mcp")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    stdin.write_all(&vec![b'x'; 64 * 1024 + 256]).unwrap();
    stdin
        .write_all(b"\n{\"jsonrpc\":\"2.0\",\"id\":42,\"method\":\"ping\"}\n")
        .unwrap();
    let mut exact = br#"{"jsonrpc":"2.0","id":43,"method":"ping"}"#.to_vec();
    exact.resize(64 * 1024, b' ');
    stdin.write_all(&exact).unwrap();
    stdin.write_all(b"\r\n").unwrap();
    drop(stdin);
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
    let replies: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(replies.len(), 3);
    assert_eq!(replies[0]["error"]["code"], -32600);
    assert!(
        replies[0]["error"]["message"]
            .as_str()
            .unwrap()
            .contains("64 KiB")
    );
    assert_eq!(replies[1], json!({"jsonrpc":"2.0","id":42,"result":{}}));
    assert_eq!(replies[2], json!({"jsonrpc":"2.0","id":43,"result":{}}));
}

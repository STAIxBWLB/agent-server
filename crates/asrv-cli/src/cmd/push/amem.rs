use std::{
    collections::BTreeMap,
    process::{Command, Stdio},
};

use asrv_server::ingest::{AmemBundle, AmemSnapshot, amem_body, amem_hash, screen_amem};
use asrv_storage::{AmemReconcile, AmemReconcileScope};
use serde::Deserialize;
use serde_json::Value;

use super::*;

const EXPORT_SCHEMA: &str = "agent-mem.project-read-only-export/v1";
const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
pub(super) struct AmemPush {
    pub(super) candidates: usize,
    pub(super) skipped_sessionless: usize,
    pub(super) withheld: usize,
    batches: Vec<Vec<u8>>,
    entry_ids: Vec<String>,
    screened_entry_ids: Vec<String>,
}

#[derive(Deserialize)]
struct Trailer {
    incomplete: bool,
    exported: usize,
    withheld: usize,
}

fn source_error(why: &'static str) -> Failure {
    Failure::new(
        "could not read the amem export",
        why,
        "Use agent-mem v0.49.0 or later and run AMEM_HOME=DIR amem project export KEY --format jsonl --read-only to diagnose the source.",
    )
}

pub(crate) fn read_command(home: &Path, args: &[&str], limit: usize) -> Result<Vec<u8>, Failure> {
    let mut child = Command::new("amem")
        .args(args)
        .env("AMEM_HOME", home)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| source_error("could not start amem"))?;
    let mut bytes = Vec::new();
    let read = child
        .stdout
        .take()
        .expect("amem stdout was piped")
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes);
    if read.is_err() || bytes.len() > limit {
        let _ = child.kill();
    }
    let status = child
        .wait()
        .map_err(|_| source_error("could not wait for amem"))?;
    if read.is_err() || bytes.len() > limit {
        return Err(source_error(
            "amem output could not be read within the size limit",
        ));
    }
    if !status.success() {
        return Err(source_error("amem exited unsuccessfully"));
    }
    Ok(bytes)
}

fn supported_version(version: &[u8]) -> bool {
    let version = std::str::from_utf8(version)
        .ok()
        .and_then(|value| value.trim().strip_prefix("amem "));
    let Some(version) = version else {
        return false;
    };
    let parts: Option<Vec<u64>> = version.split('.').map(|part| part.parse().ok()).collect();
    parts.is_some_and(|parts| matches!(parts.as_slice(), [major, minor, patch] if (*major, *minor, *patch) >= (0, 49, 0)))
}

fn snapshot(
    home: &Path,
    project: &str,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
    scope: Option<&AmemReconcileScope>,
) -> Result<AmemPush, Failure> {
    if !home
        .to_str()
        .is_some_and(|dir| !dir.is_empty() && dir.trim() == dir)
    {
        return Err(Failure::new(
            "could not read the amem export",
            "--amem-home must be a nonempty UTF-8 path without leading or trailing whitespace",
            "Pass the intended memory directory with --amem-home DIR.",
        ));
    }
    if project.trim().is_empty() || project.starts_with('-') {
        return Err(source_error("the project key is invalid"));
    }
    if !supported_version(&read_command(home, &["--version"], 256)?) {
        return Err(source_error(
            "amem must report a stable version of at least 0.49.0",
        ));
    }
    let bytes = read_command(
        home,
        &[
            "project",
            "export",
            project,
            "--format",
            "jsonl",
            "--read-only",
        ],
        MAX_EXPORT_BYTES,
    )?;
    parse_export_for_scope(&bytes, policy, counts, scope)
}

#[cfg(test)]
fn parse_export(
    bytes: &[u8],
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<AmemPush, Failure> {
    parse_export_for_scope(bytes, policy, counts, None)
}

fn parse_export_for_scope(
    bytes: &[u8],
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
    scope: Option<&AmemReconcileScope>,
) -> Result<AmemPush, Failure> {
    let invalid = || source_error("invalid read-only export");
    let export = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    let mut lines = export.lines();
    let last: Value =
        serde_json::from_str(lines.next_back().ok_or_else(invalid)?).map_err(|_| invalid())?;
    if last["schema"] != EXPORT_SCHEMA || last["type"] != "trailer" {
        return Err(source_error("read-only export has no completion trailer"));
    }
    let trailer: Trailer = serde_json::from_value(last).map_err(|_| invalid())?;
    if trailer.incomplete {
        return Err(source_error("read-only export reports incomplete coverage"));
    }
    let mut push = AmemPush {
        withheld: trailer.withheld,
        ..AmemPush::default()
    };
    let mut groups: BTreeMap<_, Vec<_>> = BTreeMap::new();
    let mut seen = 0;
    for line in lines {
        seen += 1;
        let mut row: serde_json::Map<String, Value> =
            serde_json::from_str(line).map_err(|_| invalid())?;
        let machine = remove_string(&mut row, "machineId").ok_or_else(invalid)?;
        let entry_id = remove_string(&mut row, "entryId").ok_or_else(invalid)?;
        let exported_hash = remove_string(&mut row, "contentHash").ok_or_else(invalid)?;
        if row.get("schema").and_then(Value::as_str) != Some("agent-hub.memory/v1")
            || row.get("op").and_then(Value::as_str) != Some("note")
            || row.get("id").and_then(Value::as_str) != Some(&entry_id)
            || row.get("machine").and_then(Value::as_str) != Some(&machine)
            || amem_hash(&row, true) != exported_hash
        {
            return Err(invalid());
        }
        let Some(session) = row.get("session") else {
            push.skipped_sessionless += 1;
            continue;
        };
        let session = session.as_str().ok_or_else(invalid)?.to_owned();
        let project = row
            .get("project")
            .and_then(Value::as_str)
            .ok_or_else(invalid)?
            .to_owned();
        let item = AmemSnapshot {
            entry_id,
            content_sha256: amem_hash(&row, false),
            entry: Value::Object(row),
            privacy_tier: WirePrivacy::Private,
        };
        amem_body(&machine, &project, &session, &item).map_err(source_error)?;
        let in_scope =
            scope.is_some_and(|scope| scope.machine_id == machine && scope.project_id == project);
        if let Err(dropped) = screen_amem(&item, policy) {
            if in_scope {
                push.screened_entry_ids.push(item.entry_id);
            }
            counts.add_drop(dropped);
            continue;
        }
        if in_scope {
            push.entry_ids.push(item.entry_id.clone());
        }
        push.candidates += 1;
        groups
            .entry((machine, project, session))
            .or_default()
            .push(item);
    }
    if seen != trailer.exported {
        return Err(source_error(
            "read-only export row count differs from the trailer",
        ));
    }
    for ((machine_id, project_id, session_id), items) in groups {
        let mut bundle = AmemBundle {
            machine_id,
            project_id,
            session_id,
            items: Vec::new(),
        };
        let envelope_size = encode_amem(&bundle)?.len();
        let mut bytes = envelope_size;
        for item in items {
            let size = serde_json::to_vec(&item).map_err(|_| invalid())?.len();
            if envelope_size + size > MAX_INGEST_BYTES {
                return Err(source_error("an authored note exceeds the upload limit"));
            }
            let separator = usize::from(!bundle.items.is_empty());
            if bundle.items.len() == MAX_INGEST_ITEMS || bytes + size + separator > MAX_INGEST_BYTES
            {
                push.batches.push(encode_amem(&bundle)?);
                bundle.items.clear();
                bytes = envelope_size;
            }
            bytes += size + usize::from(!bundle.items.is_empty());
            bundle.items.push(item);
        }
        push.batches.push(encode_amem(&bundle)?);
    }
    Ok(push)
}

fn remove_string(row: &mut serde_json::Map<String, Value>, key: &str) -> Option<String> {
    match row.remove(key)? {
        Value::String(value) => Some(value),
        _ => None,
    }
}

fn encode_amem(bundle: &AmemBundle) -> Result<Vec<u8>, Failure> {
    let bytes =
        serde_json::to_vec(bundle).map_err(|_| source_error("could not encode amem bundle"))?;
    if bytes.len() > MAX_INGEST_BYTES {
        return Err(source_error("an amem bundle exceeds the upload limit"));
    }
    Ok(bytes)
}

async fn send(
    client: &ApiClient,
    batches: Vec<Vec<u8>>,
    counts: &mut IngestCounts,
) -> Result<Result<(), ApiError>, Failure> {
    let url = client.url("/v1/ingest/amem")?;
    for body in batches {
        let report: IngestCounts = match client.post(url.clone(), body).await {
            Ok(report) => report,
            Err(error) => return Ok(Err(error)),
        };
        add_counts(counts, &report);
    }
    Ok(Ok(()))
}

#[derive(Deserialize)]
struct Barrier {
    barrier: i64,
}

#[derive(Deserialize)]
struct Removed {
    removed: usize,
}

fn check_machine(home: &Path, scope: &AmemReconcileScope) -> Result<(), Failure> {
    let invalid = || {
        Failure::new(
            "could not reconcile amem entries",
            "the selected machine ID does not match the memory home",
            "Pass this amem home's machine ID and the exact project key.",
        )
    };
    let path = home.join("machine.json");
    let metadata = fs::symlink_metadata(&path).map_err(|_| invalid())?;
    if !metadata.is_file() || scope.project_id.trim() != scope.project_id || metadata.len() > 4096 {
        return Err(invalid());
    }
    let mut bytes = Vec::new();
    fs::File::open(path)
        .and_then(|file| file.take(4097).read_to_end(&mut bytes))
        .map_err(|_| invalid())?;
    let identity: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
    if bytes.len() > 4096
        || identity["id"].as_str() != Some(&scope.machine_id)
        || scope.machine_id.len() != 16
        || !scope
            .machine_id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid());
    }
    Ok(())
}

type PushResult = (AmemPush, Result<usize, ApiError>);

pub(super) async fn push(
    client: Option<&ApiClient>,
    home: &Path,
    project: &str,
    scope: Option<&AmemReconcileScope>,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<PushResult, Failure> {
    if let Some(scope) = scope {
        check_machine(home, scope)?;
    }
    let barrier = if let Some((client, scope)) = client.zip(scope) {
        let url = client.url("/v1/ingest/amem/reconcile/begin")?;
        let body = serde_json::to_vec(scope).expect("scope strings serialize");
        match client.post::<Barrier>(url, body).await {
            Ok(value) => Some(value.barrier),
            Err(error) => return Ok((AmemPush::default(), Err(error))),
        }
    } else {
        None
    };
    let mut push = snapshot(home, project, policy, counts, scope)?;
    if let Some(scope) = scope {
        check_machine(home, scope)?;
    }
    let Some(client) = client else {
        return Ok((push, Ok(0)));
    };
    if let Err(error) = send(client, std::mem::take(&mut push.batches), counts).await? {
        return Ok((push, Err(error)));
    }
    if let Some((scope, barrier)) = scope.zip(barrier) {
        let manifest = AmemReconcile {
            machine_id: scope.machine_id.clone(),
            project_id: scope.project_id.clone(),
            barrier,
            entry_ids: std::mem::take(&mut push.entry_ids),
            screened_entry_ids: std::mem::take(&mut push.screened_entry_ids),
        };
        let url = client.url("/v1/ingest/amem/reconcile")?;
        let body = serde_json::to_vec(&manifest).expect("amem manifest serializes");
        if body.len() > MAX_INGEST_BYTES {
            return Err(source_error(
                "amem reconciliation manifest exceeds the upload bound",
            ));
        }
        return Ok((
            push,
            client
                .post::<Removed>(url, body)
                .await
                .map(|reply| reply.removed),
        ));
    }
    Ok((push, Ok(0)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn complete_exports_skip_sessionless_rows_and_batch_by_author() {
        let fixture = include_str!("../../../../asrv-server/tests/fixtures/amem-v0.49.0.jsonl");
        let mut row: serde_json::Map<String, Value> = serde_json::from_str(fixture).unwrap();
        for key in ["entryId", "contentHash", "machineId", "id"] {
            row.remove(key);
        }
        row.remove("session");
        let id = amem_hash(&row, false)[..32].to_owned();
        row.insert("id".into(), json!(id));
        let content_hash = amem_hash(&row, true);
        row.insert("entryId".into(), json!(id));
        row.insert("contentHash".into(), json!(content_hash));
        row.insert("machineId".into(), row["machine"].clone());
        let mut export = fixture.repeat(MAX_INGEST_ITEMS + 1);
        export.push_str(&Value::Object(row).to_string());
        export.push('\n');
        let trailer = json!({
            "schema": EXPORT_SCHEMA, "type":"trailer", "incomplete": false,
            "exported": MAX_INGEST_ITEMS + 2, "withheld": 2,
        });
        let policy = ScreenPolicy::default();
        assert!(parse_export(export.as_bytes(), &policy, &mut IngestCounts::default()).is_err());
        export.push_str(&trailer.to_string());
        let push = parse_export(export.as_bytes(), &policy, &mut IngestCounts::default())
            .unwrap_or_else(|failure| panic!("{}", failure.why));
        assert_eq!(push.candidates, MAX_INGEST_ITEMS + 1);
        assert_eq!(push.skipped_sessionless, 1);
        assert_eq!(push.withheld, 2);
        assert_eq!(push.batches.len(), 2);
        for (batch, count) in push.batches.iter().zip([MAX_INGEST_ITEMS, 1]) {
            let bundle: AmemBundle = serde_json::from_slice(batch).unwrap();
            assert_eq!(bundle.machine_id, "0123456789aabbcc");
            assert_eq!(bundle.project_id, "example.test/team/repo");
            assert_eq!(bundle.session_id, "0123456789abcdef");
            assert_eq!(bundle.items.len(), count);
        }
    }
}

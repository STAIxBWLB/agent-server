//! `asrv push --adec`: read agent-decide shadow rows only through the versioned,
//! read-only, incremental export (`adec shadow export --format jsonl`, agent-decide
//! v0.3.1). The monthly shadow files are never opened directly.

use std::process::{Command, Stdio};

use asrv_server::ingest::{
    ADEC_EXPORT_SCHEMA, AdecBundle, AdecCursor, AdecCursorState, AdecRow, adec_row_valid,
    screen_adec,
};
use serde::Deserialize;

use super::*;

/// The agent-decide release whose export contract this collector implements.
const ADEC_PIN: &str = "0.3.1";
const MAX_EXPORT_BYTES: usize = 64 * 1024 * 1024;

#[derive(Default)]
pub(super) struct AdecPush {
    pub(super) candidates: usize,
    pub(super) cursor_advanced: bool,
    pub(super) gap: Option<AdecGap>,
}

/// Lines the export skipped. agent-decide v0.3.1 moves nextCursor past invalid rows and
/// committed torn lines (they are permanent) and never past a trailing unterminated
/// line, so the cursor still advances; the gap is only reported.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AdecGap {
    pub(super) incomplete: bool,
    pub(super) torn_lines: usize,
    pub(super) invalid_rows: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Trailer {
    #[serde(rename = "type")]
    kind: String,
    schema: String,
    exported: usize,
    next_cursor: String,
    incomplete: bool,
    torn_lines: usize,
    #[serde(default)]
    invalid_rows: usize,
}

#[derive(Deserialize)]
struct Manifest {
    version: String,
}

fn source_error(why: &'static str) -> Failure {
    Failure::new(
        "could not read the adec shadow export",
        why,
        "Install agent-decide v0.3.1 and run adec shadow export --format jsonl to diagnose the source.",
    )
}

fn invalid_project() -> Failure {
    Failure::new(
        "could not push adec shadow rows",
        "--adec-project is empty, too long, has control characters or starts with '-'",
        "Pass the project these shadow rows belong to, for example --adec-project github.com/OWNER/REPO.",
    )
}

fn upload_error(why: &'static str) -> Failure {
    Failure::new(
        "could not push adec shadow rows",
        why,
        "Reproduce the export with adec shadow export --format jsonl and report the row that failed. The stored cursor was not moved.",
    )
}

fn read_command(args: &[&str], limit: usize) -> Result<Vec<u8>, Failure> {
    let mut child = Command::new("adec")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| source_error("could not start adec"))?;
    let mut bytes = Vec::new();
    let read = child
        .stdout
        .take()
        .expect("adec stdout was piped")
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes);
    if read.is_err() || bytes.len() > limit {
        let _ = child.kill();
    }
    let status = child
        .wait()
        .map_err(|_| source_error("could not wait for adec"))?;
    if read.is_err() || bytes.len() > limit {
        return Err(source_error(
            "adec output could not be read within the size limit",
        ));
    }
    if !status.success() {
        return Err(source_error("adec exited unsuccessfully"));
    }
    Ok(bytes)
}

fn pinned(manifest: &[u8]) -> bool {
    serde_json::from_slice::<Manifest>(manifest).is_ok_and(|m| m.version == ADEC_PIN)
}

struct Export {
    rows: Vec<AdecRow>,
    trailer: Trailer,
}

fn parse_export(bytes: &[u8]) -> Result<Export, Failure> {
    let invalid = || source_error("invalid adec shadow export");
    let export = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    let mut lines = export.lines();
    let trailer: Trailer = lines
        .next_back()
        .and_then(|line| serde_json::from_str(line).ok())
        .filter(|t: &Trailer| t.kind == "trailer" && t.schema == ADEC_EXPORT_SCHEMA)
        .ok_or_else(|| source_error("adec export has no completion trailer"))?;
    let mut rows = Vec::new();
    for line in lines {
        // Typed rows deny unknown fields, so a row with text-shaped fields is refused.
        let row: AdecRow = serde_json::from_str(line).map_err(|_| invalid())?;
        if !adec_row_valid(&row) {
            return Err(invalid());
        }
        rows.push(row);
    }
    if rows.len() != trailer.exported || trailer.next_cursor.is_empty() {
        return Err(invalid());
    }
    Ok(Export { rows, trailer })
}

pub(super) async fn push(
    client: Option<&ApiClient>,
    machine: &str,
    project: &str,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<(AdecPush, Result<(), ApiError>), Failure> {
    if !asrv_server::ingest::valid_project_id(project) || project.starts_with('-') {
        return Err(invalid_project());
    }
    if !pinned(&read_command(&["manifest", "--json"], 64 * 1024)?) {
        return Err(source_error("adec must report version 0.3.1"));
    }
    let mut push = AdecPush::default();
    let cursor = match client {
        Some(client) => {
            let mut url = client.url("/v1/ingest/adec/cursor")?;
            url.query_pairs_mut()
                .append_pair("machineId", machine)
                .append_pair("projectId", project);
            match client.get::<AdecCursorState>(url).await {
                Ok(state) => state.cursor,
                Err(error) => return Ok((push, Err(error))),
            }
        }
        None => None,
    };
    let mut args = vec!["shadow", "export", "--format", "jsonl", "--color", "never"];
    if let Some(cursor) = &cursor {
        args.extend(["--cursor", cursor]);
    }
    let export = parse_export(&read_command(&args, MAX_EXPORT_BYTES)?)?;
    let trailer = export.trailer;
    push.candidates = export.rows.len();
    let skipped = trailer.incomplete || trailer.torn_lines > 0 || trailer.invalid_rows > 0;
    let rows: Vec<AdecRow> = export
        .rows
        .into_iter()
        .filter(|row| match screen_adec(row, policy) {
            Ok(()) => true,
            Err(dropped) => {
                counts.add_drop(dropped);
                false
            }
        })
        .collect();
    if let Some(client) = client {
        let mut chunks: Vec<Vec<AdecRow>> = rows
            .chunks(MAX_INGEST_ITEMS)
            .map(<[AdecRow]>::to_vec)
            .collect();
        if chunks.is_empty() {
            chunks.push(Vec::new());
        }
        let last = chunks.len() - 1;
        for (index, rows) in chunks.into_iter().enumerate() {
            // Only the final request moves the cursor, after every row was accepted.
            // nextCursor never passes an unterminated line, so advancing is always safe.
            let bundle = AdecBundle {
                machine_id: machine.into(),
                project_id: project.into(),
                rows,
                cursor: (index == last).then(|| AdecCursor {
                    expected: cursor.clone(),
                    next: trailer.next_cursor.clone(),
                }),
            };
            let body = serde_json::to_vec(&bundle)
                .map_err(|_| upload_error("adec shadow rows could not be encoded as JSON"))?;
            if body.len() > MAX_INGEST_BYTES {
                return Err(upload_error(
                    "a batch of adec shadow rows exceeds the 4 MiB upload bound",
                ));
            }
            let report: IngestCounts = match client.post(client.url("/v1/ingest/adec")?, body).await
            {
                Ok(report) => report,
                Err(error) => return Ok((push, Err(error))),
            };
            add_counts(counts, &report);
        }
        push.cursor_advanced = cursor.as_deref() != Some(&trailer.next_cursor);
    }
    if skipped {
        push.gap = Some(AdecGap {
            incomplete: trailer.incomplete,
            torn_lines: trailer.torn_lines,
            invalid_rows: trailer.invalid_rows,
        });
    }
    Ok((push, Ok(())))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIRST: &str = include_str!("../../../tests/fixtures/adec-v0.3.1-first.jsonl");
    const TORN: &str = include_str!("../../../tests/fixtures/adec-v0.3.1-torn.jsonl");

    #[test]
    fn parses_pinned_exports_and_reports_torn_lines() {
        let export = parse_export(FIRST.as_bytes()).ok().unwrap();
        assert_eq!(export.rows.len(), 2);
        assert!(!export.trailer.incomplete);
        let torn = parse_export(TORN.as_bytes()).ok().unwrap();
        assert!(torn.trailer.incomplete);
        assert_eq!(torn.trailer.torn_lines, 1);
    }

    #[test]
    fn refuses_text_fields_and_missing_trailers() {
        let with_state = FIRST.replacen(
            "\"choice\":\"yes\"",
            "\"choice\":\"yes\",\"state\":\"x\"",
            1,
        );
        assert!(parse_export(with_state.as_bytes()).is_err());
        let truncated: String = FIRST.lines().take(2).collect::<Vec<_>>().join("\n");
        assert!(parse_export(truncated.as_bytes()).is_err());
        assert!(pinned(
            br#"{"name":"@staix/agent-decide","version":"0.3.1"}"#
        ));
        assert!(!pinned(br#"{"version":"0.3.0"}"#));
    }
}

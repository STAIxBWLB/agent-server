//! `asrv push --arev`: read the agent-review ledger only through its versioned,
//! read-only, incremental export (`arev export --to jsonl`, agent-review v0.20.1).
//! The raw ledger files are never opened. No `--with-text` is passed, so finding text
//! and resolve rationales never leave the machine.

use std::process::{Command, Stdio};

use asrv_server::ingest::{
    AREV_EXPORT_SCHEMA, ArevBundle, ArevCursor, ArevCursorState, ArevRow, screen_arev,
};
use serde::Deserialize;

use super::*;

/// The agent-review release whose export contract this collector implements.
pub(super) const AREV_PIN: &str = "0.20.1";
const PAGE: usize = 100;
const MAX_EXPORT_BYTES: usize = 32 * 1024 * 1024;

#[derive(Default)]
pub(super) struct ArevPush {
    pub(super) candidates: usize,
    pub(super) pages: usize,
    pub(super) cursor_advanced: bool,
    pub(super) gap: Option<ArevGap>,
}

/// An export the collector could not prove complete. Its rows are uploaded, but the
/// stored cursor stays put so the next run reads the same range again.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ArevGap {
    pub(super) incomplete: bool,
    pub(super) skipped: usize,
    pub(super) unread: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Trailer {
    #[serde(rename = "type")]
    _type: String,
    schema: String,
    exported: usize,
    #[allow(dead_code)]
    passed: usize,
    skipped: usize,
    next_cursor: String,
    unread: Vec<String>,
    incomplete: bool,
}

fn source_error(why: &'static str) -> Failure {
    Failure::new(
        "could not read the arev export",
        why,
        "Install agent-review v0.20.1 and run arev export --to jsonl --project ID to diagnose the source.",
    )
}

fn invalid_project() -> Failure {
    Failure::new(
        "could not push arev records",
        "--arev-project is empty, too long, has control characters or starts with '-'",
        "Pass the project ID shown by arev, for example --arev-project github.com/OWNER/REPO.",
    )
}

fn upload_error(why: &'static str) -> Failure {
    Failure::new(
        "could not push arev records",
        why,
        "Reproduce the page with arev export --to jsonl --project ID --limit 25 and report the oversized record. The stored cursor was not moved.",
    )
}

fn read_command(args: &[&str], limit: usize) -> Result<Vec<u8>, Failure> {
    let mut child = Command::new("arev")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| source_error("could not start arev"))?;
    let mut bytes = Vec::new();
    let read = child
        .stdout
        .take()
        .expect("arev stdout was piped")
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes);
    if read.is_err() || bytes.len() > limit {
        let _ = child.kill();
    }
    let status = child
        .wait()
        .map_err(|_| source_error("could not wait for arev"))?;
    if read.is_err() || bytes.len() > limit {
        return Err(source_error(
            "arev output could not be read within the size limit",
        ));
    }
    if !status.success() {
        return Err(source_error("arev exited unsuccessfully"));
    }
    Ok(bytes)
}

fn pinned(version: &[u8]) -> bool {
    std::str::from_utf8(version).is_ok_and(|value| value.trim() == AREV_PIN)
}

struct Page {
    rows: Vec<ArevRow>,
    trailer: Trailer,
}

fn parse_page(bytes: &[u8], project: &str) -> Result<Page, Failure> {
    let invalid = || source_error("invalid arev ledger export");
    let export = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    let mut lines = export.lines();
    let trailer: Trailer = lines
        .next_back()
        .and_then(|line| serde_json::from_str(line).ok())
        .filter(|trailer: &Trailer| {
            trailer._type == "trailer" && trailer.schema == AREV_EXPORT_SCHEMA
        })
        .ok_or_else(|| source_error("arev export has no completion trailer"))?;
    let mut rows = Vec::new();
    for line in lines {
        // Typed rows deny unknown fields, so a text-bearing export is refused here.
        let row: ArevRow = serde_json::from_str(line).map_err(|_| invalid())?;
        let (schema, row_project) = match &row {
            ArevRow::Record(r) => (&r.schema, &r.project_id),
            ArevRow::Resolve(r) => (&r.schema, &r.project_id),
        };
        if schema != AREV_EXPORT_SCHEMA || row_project != project {
            return Err(invalid());
        }
        rows.push(row);
    }
    if rows.len() != trailer.exported || trailer.next_cursor.is_empty() {
        return Err(invalid());
    }
    Ok(Page { rows, trailer })
}

pub(super) async fn push(
    client: Option<&ApiClient>,
    machine: &str,
    project: &str,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<(ArevPush, Result<(), ApiError>), Failure> {
    if !asrv_server::ingest::valid_project_id(project) || project.starts_with('-') {
        return Err(invalid_project());
    }
    if !pinned(&read_command(&["--version"], 256)?) {
        return Err(source_error("arev must report version 0.20.1"));
    }
    let mut push = ArevPush::default();
    let mut cursor = match client {
        Some(client) => {
            let mut url = client.url("/v1/ingest/arev/cursor")?;
            url.query_pairs_mut()
                .append_pair("machineId", machine)
                .append_pair("projectId", project);
            match client.get::<ArevCursorState>(url).await {
                Ok(state) => state.cursor,
                Err(error) => return Ok((push, Err(error))),
            }
        }
        None => None,
    };
    let limit = PAGE.to_string();
    loop {
        let mut args = vec!["export", "--to", "jsonl", "--project", project];
        if let Some(cursor) = &cursor {
            args.extend(["--cursor", cursor]);
        }
        args.extend(["--limit", &limit]);
        let page = parse_page(&read_command(&args, MAX_EXPORT_BYTES)?, project)?;
        push.pages += 1;
        push.candidates += page.rows.len();
        let trailer = page.trailer;
        let complete = !trailer.incomplete && trailer.skipped == 0 && trailer.unread.is_empty();
        let rows: Vec<ArevRow> = page
            .rows
            .into_iter()
            .filter(|row| match screen_arev(row, policy) {
                Ok(()) => true,
                Err(dropped) => {
                    counts.add_drop(dropped);
                    false
                }
            })
            .collect();
        let bundle = ArevBundle {
            machine_id: machine.into(),
            project_id: project.into(),
            rows,
            cursor: complete.then(|| ArevCursor {
                expected: cursor.clone(),
                next: trailer.next_cursor.clone(),
            }),
        };
        if let Some(client) = client {
            let body = serde_json::to_vec(&bundle)
                .map_err(|_| upload_error("an arev page could not be encoded as JSON"))?;
            if body.len() > MAX_INGEST_BYTES {
                return Err(upload_error(
                    "an arev export page of up to 100 records exceeds the 4 MiB upload bound",
                ));
            }
            let report: IngestCounts = match client.post(client.url("/v1/ingest/arev")?, body).await
            {
                Ok(report) => report,
                Err(error) => return Ok((push, Err(error))),
            };
            add_counts(counts, &report);
        }
        if !complete {
            push.gap = Some(ArevGap {
                incomplete: trailer.incomplete,
                skipped: trailer.skipped,
                unread: trailer.unread,
            });
            break;
        }
        if client.is_some() {
            push.cursor_advanced |= cursor.as_deref() != Some(trailer.next_cursor.as_str());
        }
        if trailer.exported < PAGE || cursor.as_deref() == Some(trailer.next_cursor.as_str()) {
            break;
        }
        cursor = Some(trailer.next_cursor);
    }
    Ok((push, Ok(())))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE_FIXTURE: &str = include_str!("../../../tests/fixtures/arev-v0.20.1-page.jsonl");
    const SKIPPED_FIXTURE: &str =
        include_str!("../../../tests/fixtures/arev-v0.20.1-skipped.jsonl");

    #[test]
    fn parses_pinned_export_pages_without_text() {
        let page = parse_page(PAGE_FIXTURE.as_bytes(), "github.com/example/demo")
            .ok()
            .unwrap();
        assert_eq!(page.rows.len(), 3);
        assert!(!page.trailer.incomplete);
        let page = parse_page(SKIPPED_FIXTURE.as_bytes(), "github.com/example/mixed")
            .ok()
            .unwrap();
        assert!(page.trailer.incomplete);
        assert_eq!(page.trailer.skipped, 1);
    }

    #[test]
    fn refuses_text_other_projects_and_missing_trailers() {
        let with_text = PAGE_FIXTURE.replacen(
            "\"path\":\"src/lib.rs\"",
            "\"path\":\"src/lib.rs\",\"text\":\"prose\"",
            1,
        );
        assert!(parse_page(with_text.as_bytes(), "github.com/example/demo").is_err());
        assert!(parse_page(PAGE_FIXTURE.as_bytes(), "github.com/example/other").is_err());
        let truncated: String = PAGE_FIXTURE.lines().take(2).collect::<Vec<_>>().join("\n");
        assert!(parse_page(truncated.as_bytes(), "github.com/example/demo").is_err());
        assert!(pinned(b"0.20.1\n"));
        assert!(!pinned(b"0.20.0\n"));
        assert!(!pinned(b"0.21.0\n"));
    }
}

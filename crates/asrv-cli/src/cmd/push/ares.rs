//! `asrv push --ares DIR`: read one agent-research study only through the versioned,
//! read-only stream (`ares study stream DIR --format jsonl --read-only`, agent-research
//! v0.10.0). Study files are never opened directly, and the free-text study question is
//! stripped before upload.
//!
//! A complete stream is a whole snapshot: the server replaces the study's rows with it.
//! An incomplete stream or a missing trailer therefore uploads nothing and keeps the
//! cursor, so a partial read never deletes stored rows.

use std::process::{Command, Stdio};

use asrv_server::ingest::{
    ARES_STREAM_SCHEMA, AresBundle, AresCounts, AresCursor, AresCursorState, AresStreamRow,
    screen_ares,
};
use serde::Deserialize;

use super::*;

/// The agent-research release whose stream contract this collector implements.
const ARES_PIN: &str = "0.10.0";
const MAX_STREAM_BYTES: usize = 16 * 1024 * 1024;

#[derive(Default)]
pub(super) struct AresPush {
    pub(super) candidates: usize,
    pub(super) removed: usize,
    pub(super) unchanged: bool,
    pub(super) cursor_advanced: bool,
    pub(super) gap: Option<AresGap>,
}

/// Why a stream was not uploaded. The cursor is kept, so the next push retries.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AresGap {
    pub(super) incomplete: bool,
    pub(super) missing_trailer: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Trailer {
    #[serde(rename = "type")]
    kind: String,
    schema: String,
    exported: usize,
    next_cursor: Option<String>,
    incomplete: bool,
    #[serde(default)]
    unchanged: bool,
}

#[derive(Deserialize)]
struct Manifest {
    version: String,
}

fn source_error(why: &'static str) -> Failure {
    Failure::new(
        "could not read the ares study stream",
        why,
        "Install agent-research v0.10.0 and run ares study stream DIR --format jsonl --read-only to diagnose the study.",
    )
}

fn upload_error(why: &'static str) -> Failure {
    Failure::new(
        "could not push the ares study",
        why,
        "Reproduce the stream with ares study stream DIR --format jsonl --read-only and report the row that failed. The stored cursor was not moved.",
    )
}

fn read_command(args: &[&str], limit: usize) -> Result<Vec<u8>, Failure> {
    let mut child = Command::new("ares")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| source_error("could not start ares"))?;
    let mut bytes = Vec::new();
    let read = child
        .stdout
        .take()
        .expect("ares stdout was piped")
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes);
    if read.is_err() || bytes.len() > limit {
        let _ = child.kill();
    }
    let status = child
        .wait()
        .map_err(|_| source_error("could not wait for ares"))?;
    if read.is_err() || bytes.len() > limit {
        return Err(source_error(
            "ares output could not be read within the size limit",
        ));
    }
    if !status.success() {
        return Err(source_error("ares exited unsuccessfully"));
    }
    Ok(bytes)
}

fn pinned(manifest: &[u8]) -> bool {
    serde_json::from_slice::<Manifest>(manifest).is_ok_and(|m| m.version == ARES_PIN)
}

/// The cursor source of a study directory: its canonical path, hashed so the path
/// itself never leaves the machine.
pub(super) fn ares_source(dir: &Path) -> Result<String, Failure> {
    let canonical = fs::canonicalize(dir).map_err(|_| {
        Failure::new(
            "could not push the ares study",
            "--ares does not name a readable study directory",
            "Pass the study directory created by ares study init, for example --ares ./my-study.",
        )
    })?;
    Ok(format!(
        "ares-dir:{:x}",
        Sha256::digest(canonical.as_os_str().as_encoded_bytes())
    ))
}

enum Stream {
    Snapshot {
        study_id: String,
        rows: Vec<AresStreamRow>,
        next_cursor: String,
    },
    Unchanged,
    Gap(AresGap),
}

fn parse_stream(bytes: &[u8]) -> Result<Stream, Failure> {
    let invalid = || source_error("invalid ares study stream");
    let stream = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    let mut lines = stream.lines();
    let Some(trailer) = lines
        .next_back()
        .and_then(|line| serde_json::from_str::<Trailer>(line).ok())
        .filter(|t| t.kind == "trailer" && t.schema == ARES_STREAM_SCHEMA)
    else {
        return Ok(Stream::Gap(AresGap {
            incomplete: true,
            missing_trailer: true,
        }));
    };
    if trailer.incomplete {
        return Ok(Stream::Gap(AresGap {
            incomplete: true,
            missing_trailer: false,
        }));
    }
    if trailer
        .next_cursor
        .as_deref()
        .is_some_and(|cursor| !asrv_storage::valid_ares_cursor(cursor))
    {
        return Err(source_error(
            "the ares stream trailer contains an invalid cursor",
        ));
    }
    if trailer.unchanged {
        return Ok(Stream::Unchanged);
    }
    let next_cursor = match trailer.next_cursor {
        Some(cursor) => cursor,
        _ => {
            return Ok(Stream::Gap(AresGap {
                incomplete: true,
                missing_trailer: false,
            }));
        }
    };
    let mut rows = Vec::new();
    for line in lines {
        let mut value: serde_json::Value = serde_json::from_str(line).map_err(|_| invalid())?;
        if value["type"] == "study" {
            // The research question is free text and never leaves the machine.
            value
                .as_object_mut()
                .ok_or_else(invalid)?
                .remove("question");
        }
        // Typed rows deny unknown fields, so any other text-shaped field is refused.
        rows.push(serde_json::from_value::<AresStreamRow>(value).map_err(|_| invalid())?);
    }
    let studies: Vec<&str> = rows
        .iter()
        .filter_map(|row| match row {
            AresStreamRow::Study(r) => Some(r.study_id.as_str()),
            _ => None,
        })
        .collect();
    if rows.len() != trailer.exported
        || studies.len() != 1
        || !asrv_storage::valid_study_id(studies[0])
    {
        return Err(invalid());
    }
    Ok(Stream::Snapshot {
        study_id: studies[0].to_owned(),
        rows,
        next_cursor,
    })
}

pub(super) async fn push(
    client: Option<&ApiClient>,
    machine: &str,
    dir: &Path,
    refresh: bool,
    custom_policy: bool,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<(AresPush, Result<(), ApiError>), Failure> {
    let source = ares_source(dir)?;
    if !pinned(&read_command(&["manifest", "--json"], 64 * 1024)?) {
        return Err(source_error("ares must report version 0.10.0"));
    }
    let mut push = AresPush::default();
    let dir_arg = dir
        .to_str()
        .ok_or_else(|| source_error("the study directory path is not valid UTF-8"))?;
    let mut args = vec![
        "study",
        "stream",
        dir_arg,
        "--format",
        "jsonl",
        "--read-only",
    ];
    if !screen_envelope(&[machine, &source], policy) {
        return Err(envelope_failure());
    }
    // A producer cursor can suppress all rows, including the study UUID.
    // Check a local full stream before contacting the server when custom literals are configured.
    if custom_policy && client.is_some() {
        match parse_stream(&read_command(&args, MAX_STREAM_BYTES)?)? {
            Stream::Snapshot { study_id, .. } if !screen_envelope(&[&study_id], policy) => {
                return Err(envelope_failure());
            }
            Stream::Snapshot { .. } => {}
            Stream::Gap(gap) => {
                push.gap = Some(gap);
                return Ok((push, Ok(())));
            }
            Stream::Unchanged => {
                return Err(source_error("the full study stream omitted its snapshot"));
            }
        }
    }
    let state = match client {
        Some(client) => {
            let mut url = client.url("/v1/ingest/ares/cursor")?;
            url.query_pairs_mut()
                .append_pair("machineId", machine)
                .append_pair("source", &source);
            match client.get::<AresCursorState>(url).await {
                Ok(state) => state,
                Err(error) => return Ok((push, Err(error))),
            }
        }
        None => AresCursorState::default(),
    };
    let cursor = state.cursor;
    if let Some(cursor) = cursor.as_deref().filter(|_| !refresh) {
        args.extend(["--cursor", cursor]);
    }
    let (study_id, mut rows, mut next_cursor) =
        match parse_stream(&read_command(&args, MAX_STREAM_BYTES)?)? {
            Stream::Unchanged => {
                push.unchanged = true;
                return Ok((push, Ok(())));
            }
            Stream::Gap(gap) => {
                push.gap = Some(gap);
                return Ok((push, Ok(())));
            }
            Stream::Snapshot {
                study_id,
                rows,
                next_cursor,
            } => (study_id, rows, next_cursor),
        };
    if !screen_envelope(&[&study_id], policy) {
        return Err(envelope_failure());
    }
    let mut revision = state.revision;
    if let Some(client) = client
        && cursor.is_none()
    {
        let mut url = client.url("/v1/ingest/ares/cursor")?;
        url.query_pairs_mut()
            .append_pair("machineId", machine)
            .append_pair("source", &source)
            .append_pair("studyId", &study_id);
        let pending = match client.get::<AresCursorState>(url).await {
            Ok(state) => state,
            Err(error) => return Ok((push, Err(error))),
        };
        if pending.revision > 0 {
            revision = pending.revision;
            // Read the full snapshot after discovering the transfer revision.
            match parse_stream(&read_command(&args, MAX_STREAM_BYTES)?)? {
                Stream::Snapshot {
                    study_id: current,
                    rows: fresh,
                    next_cursor: next,
                } if current == study_id => {
                    rows = fresh;
                    next_cursor = next;
                }
                Stream::Gap(gap) => {
                    push.gap = Some(gap);
                    return Ok((push, Ok(())));
                }
                _ => {
                    return Err(source_error(
                        "the study changed while reading the full snapshot",
                    ));
                }
            }
        }
    }
    push.candidates = rows.len();
    if rows.len() > MAX_INGEST_ITEMS {
        return Err(upload_error(
            "the study stream has more than 500 rows, and a snapshot must be sent whole",
        ));
    }
    let rows: Vec<AresStreamRow> = rows
        .into_iter()
        .filter(|row| match screen_ares(row, policy) {
            Ok(()) => true,
            Err(dropped) => {
                counts.add_drop(dropped);
                false
            }
        })
        .collect();
    if !rows
        .iter()
        .any(|row| matches!(row, AresStreamRow::Study(_)))
    {
        return Err(upload_error(
            "the study row was dropped by the screen policy",
        ));
    }
    if let Some(client) = client {
        let bundle = AresBundle {
            machine_id: machine.into(),
            study_id,
            source,
            rows,
            cursor: Some(AresCursor {
                expected: cursor.clone(),
                next: next_cursor.clone(),
                revision,
            }),
        };
        let body = serde_json::to_vec(&bundle)
            .map_err(|_| upload_error("the ares study could not be encoded as JSON"))?;
        if body.len() > MAX_INGEST_BYTES {
            return Err(upload_error(
                "the ares study snapshot exceeds the 4 MiB upload bound",
            ));
        }
        let report: AresCounts = match client.post(client.url("/v1/ingest/ares")?, body).await {
            Ok(report) => report,
            Err(error) => return Ok((push, Err(error))),
        };
        add_counts(counts, &report.counts);
        push.removed = report.removed;
        push.cursor_advanced = cursor.as_deref() != Some(&next_cursor);
    }
    Ok((push, Ok(())))
}

#[cfg(test)]
mod tests {
    use super::*;

    const FULL: &str = include_str!("../../../tests/fixtures/ares-v0.10.0-full.jsonl");
    const UNCHANGED: &str = include_str!("../../../tests/fixtures/ares-v0.10.0-unchanged.jsonl");

    #[test]
    fn parses_pinned_streams_and_strips_the_question() {
        let Stream::Snapshot { rows, study_id, .. } = parse_stream(FULL.as_bytes()).ok().unwrap()
        else {
            panic!("complete stream");
        };
        assert_eq!(study_id, "fd755a3f-7f3a-4617-bf88-4cef7affdec6");
        assert_eq!(rows.len(), 4);
        let json = serde_json::to_string(&rows).unwrap();
        assert!(!json.contains("question") && !json.contains("Does caching help"));
        assert!(matches!(
            parse_stream(UNCHANGED.as_bytes()).ok().unwrap(),
            Stream::Unchanged
        ));
    }

    #[test]
    fn incomplete_or_untrailed_streams_are_gaps_and_text_fields_are_refused() {
        let incomplete = FULL.replace("\"incomplete\":false", "\"incomplete\":true");
        assert!(matches!(
            parse_stream(incomplete.as_bytes()).ok().unwrap(),
            Stream::Gap(AresGap {
                incomplete: true,
                missing_trailer: false
            })
        ));
        let truncated: String = FULL.lines().take(3).collect::<Vec<_>>().join("\n");
        assert!(matches!(
            parse_stream(truncated.as_bytes()).ok().unwrap(),
            Stream::Gap(AresGap {
                missing_trailer: true,
                ..
            })
        ));
        let with_text = FULL.replacen(
            "\"status\":\"planned\"",
            "\"status\":\"planned\",\"claim\":\"x\"",
            1,
        );
        assert!(parse_stream(with_text.as_bytes()).is_err());
        assert!(pinned(br#"{"v":1,"name":"ares","version":"0.10.0"}"#));
        assert!(!pinned(br#"{"version":"0.9.0"}"#));
    }
}

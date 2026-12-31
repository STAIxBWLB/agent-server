//! `asrv push --ahub DIR`: read the hub event log of the project at DIR only through
//! its versioned, read-only, incremental export
//! (`ahub export --format jsonl --read-only`, agent-hub v0.58.0 and later, including
//! the optional fields added in v0.62.0). The hub's
//! board, database and raw event files are never opened, and nothing is written there.

use std::{
    path::Path,
    process::{Command, Stdio},
};

use asrv_server::ingest::{
    AHUB_EXPORT_SCHEMA, AhubBundle, AhubCursor, AhubCursorState, AhubRow, ahub_row_valid,
    screen_ahub,
};
use asrv_storage::AhubLoss;
use serde::Deserialize;

use super::*;

/// The first agent-hub release with the read-only events export (agent-hub#1959).
pub(super) const AHUB_MIN: (u64, u64, u64) = (0, 58, 0);
// A full skill snapshot (128 IDs and 128 read pairs) takes under 30 KiB.
// Bound the upstream page so every upload fits with its own trailer cursor.
const PAGE: usize = 128;
const MAX_EXPORT_BYTES: usize = 32 * 1024 * 1024;
/// Pages discovery reads past row-free lost ranges before giving up for this run.
const MAX_DISCOVERY_PAGES: usize = 100;

#[derive(Default)]
pub(super) struct AhubPush {
    pub(super) candidates: usize,
    pub(super) pages: usize,
    pub(super) project_id: Option<String>,
    pub(super) cursor_advanced: bool,
    pub(super) gap: Option<AhubGap>,
}

/// An export page that was not complete. `kept` says whether the stored cursor stayed
/// put (a retryable read) or moved past a gap the hub can no longer fill.
#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AhubGap {
    pub(super) reason: String,
    pub(super) kept: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Trailer {
    #[serde(rename = "type")]
    kind: String,
    schema: String,
    exported: usize,
    next_cursor: Option<String>,
    complete: bool,
    #[serde(default)]
    reason: Option<String>,
    gap: Option<Gap>,
    unparsed: Option<Unparsed>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Gap {
    Rotated { from: u64, to: u64 },
    Replaced { epoch: String, from: u64 },
}

#[derive(Deserialize)]
struct Unparsed {
    from: u64,
    to: u64,
    count: u64,
}

impl Trailer {
    // The cursor is opaque. Only a replacement names an old epoch. All
    // other ranges refer to the stream of the retained rows.
    fn losses(&self, epoch: &str, prefix: &[Trailer]) -> Result<Vec<AhubLoss>, Failure> {
        // Walk backwards to attribute any row-free discovery pages to the
        // stream they came from, even across a replacement.
        let mut stream = epoch;
        let mut losses = Vec::new();
        for trailer in std::iter::once(self).chain(prefix.iter().rev()) {
            trailer.append_losses(stream, &mut losses)?;
            if let Some(Gap::Replaced { epoch, .. }) = &trailer.gap {
                stream = epoch;
            }
        }
        if !losses.iter().all(AhubLoss::valid) {
            return Err(source_error("invalid ahub loss range"));
        }
        Ok(losses)
    }

    fn append_losses(&self, epoch: &str, losses: &mut Vec<AhubLoss>) -> Result<(), Failure> {
        let invalid = || source_error("invalid ahub loss range");
        match (self.reason.as_deref(), &self.gap) {
            (Some("rotated"), Some(Gap::Rotated { from, to })) => {
                losses.push(AhubLoss {
                    epoch: epoch.into(),
                    from: *from,
                    to: *to,
                });
            }
            (Some("replaced"), Some(Gap::Replaced { epoch, from })) => {
                // The end of the old stream is unknown.
                losses.push(AhubLoss {
                    epoch: epoch.clone(),
                    from: *from,
                    to: i64::MAX as u64,
                });
            }
            (Some("unparsed"), None) if self.unparsed.is_some() => {}
            (_, None) if !self.permanent_gap() && self.unparsed.is_none() => {}
            _ => return Err(invalid()),
        }
        // A rotated or replaced page can also contain malformed lines.
        if let Some(range) = &self.unparsed {
            if range.count == 0 {
                return Err(invalid());
            }
            losses.push(AhubLoss {
                epoch: epoch.into(),
                from: range.from,
                to: range.to,
            });
        }
        Ok(())
    }

    /// Rotated, replaced and unparsed ranges are gone for good: the hub already moved
    /// its cursor past them, so keeping ours would re-report the same gap forever.
    fn permanent_gap(&self) -> bool {
        matches!(
            self.reason.as_deref(),
            Some("rotated" | "replaced" | "unparsed")
        )
    }
}

fn source_error(why: &'static str) -> Failure {
    Failure::new(
        "could not read the ahub export",
        why,
        "Install agent-hub v0.58.0 or later and run ahub export --format jsonl --read-only in the project directory, as the person, to diagnose the source.",
    )
}

fn upload_error(why: &'static str) -> Failure {
    Failure::new(
        "could not push ahub events",
        why,
        "Reproduce the page with ahub export --format jsonl --read-only --limit 25 and report it. The stored cursor was not moved.",
    )
}

struct Output {
    stdout: Vec<u8>,
    code: Option<i32>,
}

fn run(dir: &Path, args: &[&str], limit: usize) -> Result<Output, Failure> {
    let mut child = Command::new("ahub")
        .args(args)
        .current_dir(dir)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|_| source_error("could not start ahub"))?;
    let mut bytes = Vec::new();
    let read = child
        .stdout
        .take()
        .expect("ahub stdout was piped")
        .take((limit + 1) as u64)
        .read_to_end(&mut bytes);
    if read.is_err() || bytes.len() > limit {
        let _ = child.kill();
    }
    let status = child
        .wait()
        .map_err(|_| source_error("could not wait for ahub"))?;
    if read.is_err() || bytes.len() > limit {
        return Err(source_error(
            "ahub output could not be read within the size limit",
        ));
    }
    Ok(Output {
        stdout: bytes,
        code: status.code(),
    })
}

fn supported(version: &[u8]) -> bool {
    let Some(parts) = std::str::from_utf8(version)
        .ok()
        .map(str::trim)
        .and_then(|v| v.split_once('-').map_or(Some(v), |(core, _)| Some(core)))
        .map(|core| core.split('.').map(str::parse::<u64>).collect::<Vec<_>>())
    else {
        return false;
    };
    match parts.as_slice() {
        [Ok(major), Ok(minor), Ok(patch)] => (*major, *minor, *patch) >= AHUB_MIN,
        _ => false,
    }
}

struct Page {
    rows: Vec<AhubRow>,
    trailer: Trailer,
}

/// Parse one export page. Exit 0 is a page; exit 1 (unreadable) and 75 (no identity
/// yet, unstable) still print a trailer that keeps the cursor. Anything else is a
/// refusal, such as an agent session asking for the person-only export.
fn parse_page(output: &Output) -> Result<Page, Failure> {
    let invalid = || source_error("invalid ahub events export");
    let export = std::str::from_utf8(&output.stdout).map_err(|_| invalid())?;
    let mut lines = export.lines();
    let trailer = lines
        .next_back()
        .and_then(|line| serde_json::from_str::<Trailer>(line).ok())
        .filter(|t| t.kind == "trailer" && t.schema == AHUB_EXPORT_SCHEMA);
    let Some(trailer) = trailer.filter(|_| matches!(output.code, Some(0 | 1 | 75))) else {
        return Err(if output.code == Some(0) {
            source_error("ahub export has no completion trailer")
        } else {
            source_error(
                "ahub refused the export; it runs only as the person, outside agent sessions",
            )
        });
    };
    let mut rows = Vec::new();
    for line in lines {
        // Typed rows deny unknown fields, including any unrecognized event text.
        let row: AhubRow = serde_json::from_str(line).map_err(|_| invalid())?;
        rows.push(row);
    }
    let consistent = rows.first().is_none_or(|first| {
        rows.iter()
            .all(|row| row.epoch == first.epoch && ahub_row_valid(row, &first.project_id))
    });
    if rows.len() > PAGE || rows.len() != trailer.exported
        || !consistent
        // An empty or absent log has no epoch yet: complete, no row and no cursor.
        || (trailer.complete
            && (trailer.reason.is_some()
                || (trailer.next_cursor.is_none() && trailer.exported > 0)))
        || (trailer.permanent_gap() && trailer.next_cursor.is_none())
    {
        return Err(invalid());
    }
    Ok(Page { rows, trailer })
}

fn export(dir: &Path, cursor: Option<&str>) -> Result<Page, Failure> {
    let limit = PAGE.to_string();
    let mut args = vec!["export", "--format", "jsonl", "--read-only"];
    if let Some(cursor) = cursor {
        args.extend(["--cursor", cursor]);
    }
    args.extend(["--limit", &limit]);
    parse_page(&run(dir, &args, MAX_EXPORT_BYTES)?)
}

pub(super) async fn push(
    client: Option<&ApiClient>,
    machine: &str,
    dir: &Path,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<(AhubPush, Result<(), ApiError>), Failure> {
    let version = run(dir, &["--version"], 256)?;
    if version.code != Some(0) || !supported(&version.stdout) {
        return Err(source_error("ahub must report version 0.58.0 or later"));
    }
    let mut push = AhubPush::default();
    // The hub derives the project ID; the first row read from the start names it. A
    // page can hold no row when it covers only a lost range (an unparsed prefix, for
    // example), so discovery follows nextCursor across such ranges, bounded.
    let mut page = export(dir, None)?;
    let mut prefix = Vec::new();
    let mut discovery = 1;
    while page.rows.is_empty()
        && page.trailer.permanent_gap()
        && discovery < MAX_DISCOVERY_PAGES
        && let Some(next) = page.trailer.next_cursor.clone()
    {
        prefix.push(page.trailer);
        page = export(dir, Some(&next))?;
        discovery += 1;
    }
    let Some(first) = page.rows.first() else {
        push.pages = discovery;
        if !page.trailer.complete {
            push.gap = Some(AhubGap {
                reason: page.trailer.reason.clone().unwrap_or_default(),
                kept: true,
            });
        }
        return Ok((push, Ok(())));
    };
    let project = first.project_id.clone();
    let mut epoch = first.epoch.clone();
    if !asrv_server::ingest::valid_project_id(&project) || !screen_envelope(&[&project], policy) {
        return Err(envelope_failure());
    }
    push.project_id = Some(project.clone());
    let mut cursor = match client {
        Some(client) => {
            let mut url = client.url("/v1/ingest/ahub/cursor")?;
            url.query_pairs_mut()
                .append_pair("machineId", machine)
                .append_pair("projectId", &project);
            match client.get::<AhubCursorState>(url).await {
                Ok(state) => state.cursor,
                Err(error) => return Ok((push, Err(error))),
            }
        }
        None => None,
    };
    if cursor.is_some() {
        // The probe from offset zero does not represent a loss relative
        // to a saved cursor. Only send ranges from the resumed export.
        prefix.clear();
        page = export(dir, cursor.as_deref())?;
    }
    loop {
        push.pages += 1;
        push.candidates += page.rows.len();
        let trailer = page.trailer;
        if page.rows.iter().any(|row| row.project_id != project) {
            return Err(source_error("ahub export changed project between pages"));
        }
        if let Some(first) = page.rows.first() {
            epoch.clone_from(&first.epoch);
        } else if matches!(trailer.gap, Some(Gap::Replaced { .. })) && trailer.unparsed.is_some() {
            // The log may have been replaced after the discovery probe.
            return Err(Failure::new(
                "could not push ahub events",
                "the replaced ahub log has unparsed events but no row identifying the new epoch",
                "The cursor was kept. Rerun the same push after agent-hub writes the next parseable event so the collector can identify the new log and record the loss.",
            ));
        }
        let mut losses = trailer.losses(&epoch, &prefix)?;
        prefix.clear();
        let advance = (trailer.complete || trailer.permanent_gap())
            .then(|| trailer.next_cursor.clone())
            .flatten();
        let mut rows = Vec::new();
        for row in page.rows {
            match screen_ahub(&row, policy) {
                Ok(()) => rows.push(row),
                Err(_) if row.is_read_receipt() => {
                    return Err(Failure::new(
                        "could not push ahub events",
                        "an ahub read receipt failed screening under the collector's policy",
                        "The cursor was kept. Review the built-in secret and PII checks and any denyPaths or piiPatterns in --policy-file. After correcting the policy, rerun the same push to resume at this page.",
                    ));
                }
                Err(dropped) => {
                    losses.extend(row.screened_task_loss());
                    counts.add_drop(dropped);
                }
            }
        }
        if !losses.iter().all(AhubLoss::valid) {
            return Err(upload_error(
                "an ahub loss exceeds the supported offset range",
            ));
        }
        if losses
            .iter()
            .any(|loss| !screen_envelope(&[&loss.epoch], policy))
        {
            return Err(envelope_failure());
        }
        let bundle = AhubBundle {
            machine_id: machine.into(),
            project_id: project.clone(),
            rows,
            losses,
            cursor: advance.clone().map(|next| AhubCursor {
                expected: cursor.clone(),
                next,
            }),
        };
        if let Some(client) = client
            && (!bundle.rows.is_empty() || !bundle.losses.is_empty() || bundle.cursor.is_some())
        {
            let body = serde_json::to_vec(&bundle)
                .map_err(|_| upload_error("an ahub page could not be encoded as JSON"))?;
            if body.len() > MAX_INGEST_BYTES {
                return Err(upload_error(
                    "an ahub export page exceeds the 4 MiB upload bound",
                ));
            }
            let report: IngestCounts = match client.post(client.url("/v1/ingest/ahub")?, body).await
            {
                Ok(report) => report,
                Err(ApiError::Response {
                    status: 400,
                    code: Some(code),
                    cause: Some(cause),
                    ..
                }) if code == "invalid_ahub_bundle"
                    && cause == AhubBundle::RECEIPT_SCREENED_CAUSE =>
                {
                    return Err(Failure::new(
                        "could not push ahub events",
                        AhubBundle::RECEIPT_SCREENED_CAUSE,
                        AhubBundle::RECEIPT_SCREENED_NEXT,
                    ));
                }
                Err(error) => return Ok((push, Err(error))),
            };
            add_counts(counts, &report);
        }
        if !trailer.complete {
            push.gap = Some(AhubGap {
                reason: trailer.reason.clone().unwrap_or_default(),
                kept: advance.is_none(),
            });
        }
        let Some(next) = advance else { break };
        let moved = cursor.as_deref() != Some(next.as_str());
        if client.is_some() {
            push.cursor_advanced |= moved;
        }
        if trailer.exported < PAGE || !moved {
            break;
        }
        cursor = Some(next);
        page = export(dir, cursor.as_deref())?;
    }
    Ok((push, Ok(())))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE_FIXTURE: &str = include_str!("../../../tests/fixtures/ahub-v0.58.0-page.jsonl");
    const V062_FIXTURE: &str = include_str!("../../../tests/fixtures/ahub-v0.62.0-page.jsonl");
    const ROTATED_FIXTURE: &str =
        include_str!("../../../tests/fixtures/ahub-v0.58.0-rotated.jsonl");
    const NO_IDENTITY_FIXTURE: &str =
        include_str!("../../../tests/fixtures/ahub-v0.58.0-no-identity.jsonl");
    const EMPTY_FIXTURE: &str = include_str!("../../../tests/fixtures/ahub-v0.58.0-empty.jsonl");

    #[test]
    fn accepts_the_empty_log_page() {
        let page = parse_page(&output(EMPTY_FIXTURE, 0)).ok().unwrap();
        assert!(page.rows.is_empty() && page.trailer.complete);
        assert_eq!(page.trailer.next_cursor, None);
    }

    fn output(text: &str, code: i32) -> Output {
        Output {
            stdout: text.as_bytes().to_vec(),
            code: Some(code),
        }
    }

    #[test]
    fn ahub_binds_discovery_losses_to_the_right_side_of_a_replacement() {
        let prior = parse_page(&output(ROTATED_FIXTURE, 0))
            .ok()
            .unwrap()
            .trailer;
        let old = "a".repeat(32);
        let current = "b".repeat(32);
        let mut trailer = parse_page(&output(
            include_str!("../../../tests/fixtures/ahub-v0.58.0-unparsed.jsonl"),
            0,
        ))
        .ok()
        .unwrap()
        .trailer;
        trailer.reason = Some("replaced".into());
        trailer.gap = Some(Gap::Replaced {
            epoch: old.clone(),
            from: 800,
        });
        let losses = trailer.losses(&current, &[prior]).ok().unwrap();
        assert_eq!(
            losses,
            [
                AhubLoss {
                    epoch: old.clone(),
                    from: 800,
                    to: i64::MAX as u64
                },
                AhubLoss {
                    epoch: current.clone(),
                    from: 77,
                    to: 94
                },
                AhubLoss {
                    epoch: old,
                    from: 176,
                    to: 613
                },
            ]
        );
        trailer.reason = Some("rotated".into());
        assert!(trailer.losses(&current, &[]).is_err());
        trailer.gap = Some(Gap::Rotated { from: 99, to: 98 });
        assert!(trailer.losses(&current, &[]).is_err());
    }

    #[test]
    fn parses_pinned_export_pages_and_classifies_gaps() {
        let page = parse_page(&output(PAGE_FIXTURE, 0)).ok().unwrap();
        assert_eq!(page.rows.len(), 4);
        assert!(page.trailer.complete);
        assert!(page.rows[3].pii);
        for (row, raw) in page.rows.iter().zip(PAGE_FIXTURE.lines()) {
            assert_eq!(serde_json::to_string(row).unwrap(), raw);
        }
        let rotated = parse_page(&output(ROTATED_FIXTURE, 0)).ok().unwrap();
        assert_eq!(rotated.rows.len(), 2);
        assert!(!rotated.trailer.complete && rotated.trailer.permanent_gap());
        let waiting = parse_page(&output(NO_IDENTITY_FIXTURE, 75)).ok().unwrap();
        assert!(waiting.rows.is_empty());
        assert!(!waiting.trailer.permanent_gap());
        assert_eq!(waiting.trailer.next_cursor, None);
    }

    #[test]
    fn parses_and_canonically_preserves_v062_optional_fields() {
        let page = parse_page(&output(V062_FIXTURE, 0)).ok().unwrap();
        assert_eq!(page.rows.len(), 2);
        assert_eq!(page.rows[0].event.as_deref(), Some("done"));
        assert_eq!(page.rows[0].state.as_deref(), Some("approved"));
        assert_eq!(page.rows[0].class.as_deref(), Some("implement"));
        assert_eq!(page.rows[1].provider.as_deref(), Some("synthetic-provider"));
        assert_eq!(
            page.rows[1].served_model.as_deref(),
            Some("synthetic-model-1")
        );
        assert_eq!(
            serde_json::to_string(&page.rows[0]).unwrap(),
            V062_FIXTURE.lines().next().unwrap()
        );
        assert_eq!(
            serde_json::to_string(&page.rows[1]).unwrap(),
            V062_FIXTURE.lines().nth(1).unwrap()
        );
    }

    #[test]
    fn ahub_v065_mixed_pages_keep_the_tagged_projection() {
        // Synthetic exportEvents pages from agent-hub v0.65.0 (f6fa5996c02c), and
        // the spec page with the v0.66.0 `specsCovering` field. The `specsFreshness`
        // page is synthetic too: no agent-hub release writes that field yet.
        for (fixture, count) in [
            (
                include_str!("../../../tests/fixtures/ahub-v0.65.0-one-of-eleven.jsonl"),
                1,
            ),
            (
                include_str!("../../../tests/fixtures/ahub-v0.65.0-spec.jsonl"),
                7,
            ),
            (
                include_str!("../../../tests/fixtures/ahub-v0.66.0-spec.jsonl"),
                7,
            ),
            (
                include_str!("../../../tests/fixtures/ahub-specs-freshness-page.jsonl"),
                6,
            ),
            (
                include_str!("../../../tests/fixtures/ahub-v0.65.0-skill.jsonl"),
                8,
            ),
        ] {
            let page = parse_page(&output(fixture, 0)).unwrap_or_else(|e| panic!("{}", e.why));
            assert!(page.trailer.complete);
            assert_eq!(page.rows.len(), count);
            for (row, line) in page.rows.iter().zip(fixture.lines()) {
                assert_eq!(serde_json::to_string(row).unwrap(), line);
            }
        }
    }

    #[test]
    fn parses_and_canonically_preserves_adec_route_fields() {
        const ADEC_FIXTURE: &str =
            include_str!("../../../tests/fixtures/ahub-adec-route-page.jsonl");
        let page = parse_page(&output(ADEC_FIXTURE, 0)).ok().unwrap();
        assert_eq!(page.rows.len(), 3);
        assert_eq!(page.rows[0].adec_applied, Some(true));
        assert!(page.rows[1].adec_id.is_some() && page.rows[1].adec_applied.is_none());
        assert!(page.rows[2].adec_id.is_none());
        for (row, line) in page.rows.iter().zip(ADEC_FIXTURE.lines()) {
            assert_eq!(serde_json::to_string(row).unwrap(), line);
        }
    }

    #[test]
    fn refuses_text_mixed_projects_refusals_and_missing_trailers() {
        let with_text =
            PAGE_FIXTURE.replacen("\"kind\":\"task\"", "\"kind\":\"task\",\"body\":\"x\"", 1);
        assert!(parse_page(&output(&with_text, 0)).is_err());
        let mixed = PAGE_FIXTURE.replacen("local:0123456789abcdef", "local:other", 2);
        assert!(parse_page(&output(&mixed, 0)).is_err());
        let truncated: String = PAGE_FIXTURE.lines().take(2).collect::<Vec<_>>().join("\n");
        assert!(parse_page(&output(&truncated, 0)).is_err());
        // A refusal prints no trailer and exits 1 or 2.
        assert!(parse_page(&output("", 1)).is_err());
        assert!(parse_page(&output(NO_IDENTITY_FIXTURE, 2)).is_err());
        assert!(supported(b"0.58.0\n"));
        assert!(supported(b"0.59.0\n"));
        assert!(supported(b"0.62.0\n"));
        assert!(supported(b"1.0.0-rc.1\n"));
        assert!(!supported(b"0.57.9\n"));
        assert!(!supported(b"v0.58\n"));
    }
}

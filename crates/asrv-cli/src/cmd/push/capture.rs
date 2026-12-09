use asrv_server::ingest::capture::{
    CAPTURE_PII_LOCAL_ONLY, CaptureExport, MAX_CAPTURE_EXPORT_BYTES, parse_export, prepare,
    valid_request,
};

use super::*;

fn error(why: &'static str) -> Failure {
    Failure::new(
        "could not read finished-session capture",
        why,
        "Run from the selected project with agent-mem v0.52.0 or v0.53.0 and check the person's capture export opt-in.",
    )
}

pub(super) fn snapshot(
    home: &Path,
    project: &str,
    session: &str,
    machine: Option<&str>,
    policy: &ScreenPolicy,
) -> Result<(Option<CaptureExport>, usize), Failure> {
    if !valid_request(project, session)
        || !home
            .to_str()
            .is_some_and(|path| !path.is_empty() && path.trim() == path)
    {
        return Err(error("invalid capture export arguments"));
    }
    let version = amem::read_command(home, &["--version"], 256)
        .map_err(|_| error("amem version is unavailable"))?;
    if !matches!(version.trim_ascii(), b"amem 0.52.0" | b"amem 0.53.0") {
        return Err(error("amem capture export version is unsupported"));
    }
    let bytes = amem::read_command(
        home,
        &[
            "capture",
            "export",
            project,
            "--session",
            session,
            "--format",
            "jsonl",
            "--read-only",
        ],
        MAX_CAPTURE_EXPORT_BYTES,
    )
    .map_err(|_| error("amem refused or returned an incomplete export"))?;
    let (export, withheld) = parse_export(&bytes, project, session).map_err(error)?;
    let Some(mut export) = export else {
        return Ok((None, withheld));
    };
    if machine.is_some_and(|machine| machine != export.machine_id) {
        return Err(error(
            "capture machine does not match the requested machine",
        ));
    }
    let accepted = prepare(&export, policy, true).map_err(|why| {
        if why == CAPTURE_PII_LOCAL_ONLY {
            Failure::new(
                "could not upload finished-session capture",
                "session contains PII rows; PII sessions are not uploaded",
                "Keep this session local and choose another session to upload.",
            )
        } else if why == asrv_server::ingest::ENVELOPE_SCREENED {
            envelope_failure()
        } else {
            error(why)
        }
    })?;
    let ids = accepted
        .session
        .rows
        .iter()
        .map(|row| row.id.as_str())
        .collect::<std::collections::HashSet<_>>();
    export
        .rows
        .retain(|row| row["rowId"].as_str().is_some_and(|id| ids.contains(id)));
    Ok((
        (!export.rows.is_empty()).then_some(export),
        withheld.saturating_add(accepted.withheld),
    ))
}

pub(super) fn encode_upload(export: &CaptureExport) -> Result<Vec<u8>, Failure> {
    let failure = |why| {
        Failure::new(
            "could not upload finished-session capture",
            why,
            "Inspect the local export with amem capture export KEY --session HASH --format jsonl --read-only.",
        )
    };
    let bytes =
        serde_json::to_vec(export).map_err(|_| failure("could not encode capture bundle"))?;
    if bytes.len() > MAX_CAPTURE_EXPORT_BYTES {
        return Err(failure("capture bundle exceeds the upload bound"));
    }
    Ok(bytes)
}

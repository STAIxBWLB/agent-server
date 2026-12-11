#[path = "push/adec.rs"]
mod adec;
#[path = "push/ahub.rs"]
mod ahub;
#[path = "push/capture.rs"]
mod capture;

#[path = "push/amem.rs"]
pub(super) mod amem;
#[path = "push/ares.rs"]
mod ares;
#[path = "push/arev.rs"]
mod arev;

use std::{
    fs,
    io::{self, Read},
    path::Path,
};

use asrv_index::ScreenPolicy;
use asrv_server::ingest::{
    CursorState, IngestCounts, MAX_INGEST_BYTES, MAX_INGEST_ITEMS, VmemBundle, VmemSnapshot,
    WirePrivacy, screen_envelope, screen_snapshot, valid_id,
};
use clap::Args;
use sha2::{Digest, Sha256};

use crate::{
    Failure,
    api_client::{ApiClient, ApiError, ConnectionArgs},
    cli::Cli,
    output,
};

#[derive(Args)]
pub struct PushCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    #[arg(long, env = "ASRV_MACHINE_ID")]
    machine_id: Option<String>,
    #[arg(
        long,
        value_name = "ID:DIR",
        required_unless_present_any = ["amem_home", "arev", "adec", "ares", "ahub"],
        requires = "machine_id"
    )]
    vmem_vault: Vec<String>,
    #[arg(long, value_name = "DIR", requires = "amem_project")]
    amem_home: Option<std::path::PathBuf>,
    #[arg(long, value_name = "KEY", requires = "amem_home")]
    amem_project: Option<String>,
    /// Push only one opted-in finished session from the current amem project.
    #[arg(long, value_name = "HASH", requires_all = ["amem_home", "amem_project"], conflicts_with_all = ["amem_reconcile", "vmem_vault", "arev", "adec", "ares", "ahub"])]
    capture_session: Option<String>,
    /// Withdraw entries absent from this machine's complete amem project export.
    #[arg(long, requires_all = ["amem_home", "amem_project", "machine_id"])]
    amem_reconcile: bool,
    /// Push agent-review ledger rows read through `arev export --to jsonl` (v0.20.1).
    #[arg(long, requires_all = ["arev_project", "machine_id"])]
    arev: bool,
    #[arg(long, value_name = "ID", requires = "arev")]
    arev_project: Option<String>,
    /// Push agent-decide shadow rows read through `adec shadow export --format jsonl` (v0.3.1).
    #[arg(long, requires_all = ["adec_project", "machine_id"])]
    adec: bool,
    #[arg(long, value_name = "ID", requires = "adec")]
    adec_project: Option<String>,
    /// Push one agent-research study read through `ares study stream DIR --format jsonl --read-only` (v0.10.0).
    #[arg(
        long,
        value_name = "DIR",
        requires = "machine_id",
        conflicts_with = "capture_session"
    )]
    ares: Option<std::path::PathBuf>,
    /// Refresh the full ares snapshot after editing study stream settings.
    #[arg(long, requires = "ares")]
    ares_refresh: bool,
    /// Push agent-hub event rows of the project at DIR read through `ahub export --format jsonl --read-only` (v0.58.0+).
    #[arg(
        long,
        value_name = "DIR",
        requires = "machine_id",
        conflicts_with = "capture_session"
    )]
    ahub: Option<std::path::PathBuf>,
    #[arg(long)]
    dry_run: bool,
    #[arg(long)]
    fail_open: bool,
    #[arg(long)]
    policy_file: Option<std::path::PathBuf>,
}

fn failed(why: impl Into<String>) -> Failure {
    Failure::new(
        "could not push vault snapshots",
        why,
        "Check --vmem-vault, --machine-id and the vault files.",
    )
}

fn envelope_failure() -> Failure {
    Failure::new(
        "could not push",
        asrv_server::ingest::ENVELOPE_CAUSE,
        asrv_server::ingest::ENVELOPE_NEXT,
    )
}

fn push_failure(error: ApiError) -> Failure {
    if matches!(&error, ApiError::Response { code: Some(code), .. }
        if code == asrv_server::ingest::ENVELOPE_SCREENED)
    {
        return envelope_failure();
    }
    let unreachable = matches!(error, ApiError::Unreachable);
    let mut failure = error.failure();
    if unreachable {
        failure.next = "Check the endpoint and server status, then re-run asrv push.";
    }
    failure
}

fn note(path: &Path, stem: String) -> io::Result<VmemSnapshot> {
    let mut bytes = Vec::new();
    fs::File::open(path)?
        .take((MAX_INGEST_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_INGEST_BYTES {
        return Err(io::Error::other("a note exceeds the upload bound"));
    }
    let content_sha256 = format!("{:x}", Sha256::digest(&bytes));
    let body = String::from_utf8(bytes).map_err(|_| io::Error::other("a note is not UTF-8"))?;
    // Unknown or absent classifications stay private. Canonical Markdown bytes
    // are transferred intact, including the frontmatter read by vmem.
    let frontmatter = body.lines().next().is_some_and(|line| line == "---");
    let explicitly_pii = frontmatter
        && body
            .lines()
            .skip(1)
            .take_while(|line| *line != "---")
            .any(|line| {
                line.split_once(':').is_some_and(|(key, value)| {
                    key.trim() == "privacyTier"
                        && value
                            .trim()
                            .trim_matches(['"', '\''])
                            .eq_ignore_ascii_case("pii")
                })
            });
    Ok(VmemSnapshot {
        stem,
        content_sha256,
        body,
        updated: None,
        frontmatter: None,
        privacy_tier: if explicitly_pii {
            WirePrivacy::Pii
        } else {
            WirePrivacy::Private
        },
    })
}

fn snapshot(
    dir: &Path,
    policy: &ScreenPolicy,
    counts: &mut IngestCounts,
) -> Result<Vec<VmemSnapshot>, Failure> {
    let root = dir.join("notes");
    let metadata =
        fs::symlink_metadata(&root).map_err(|_| failed("vault notes directory is unavailable"))?;
    if !metadata.is_dir() {
        return Err(failed("vault notes must be a physical directory"));
    }
    let entries = fs::read_dir(root).map_err(|_| failed("could not read vault notes"))?;
    let mut items = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|_| failed("could not enumerate vault notes"))?;
        let ty = entry
            .file_type()
            .map_err(|_| failed("could not inspect a vault note"))?;
        let name = entry.file_name();
        let Some(stem) = name
            .to_str()
            .and_then(|name| name.strip_suffix(".md"))
            .filter(|stem| !stem.starts_with('.'))
        else {
            continue;
        };
        if ty.is_symlink() {
            return Err(failed("symlinked notes are not supported"));
        }
        if !ty.is_file() {
            continue;
        }
        let snapshot = note(&entry.path(), stem.into())
            .map_err(|_| failed("a vault note could not be read within the upload bounds"))?;
        match screen_snapshot(&snapshot, policy) {
            Ok(()) => items.push(snapshot),
            Err(dropped) => counts.add_drop(dropped),
        }
    }
    items.sort_unstable_by(|a, b| a.stem.cmp(&b.stem));
    Ok(items)
}

async fn push_capture(
    cli: &Cli,
    cmd: &PushCommand,
    session: &str,
    policy: &ScreenPolicy,
    client: Option<&ApiClient>,
) -> Result<(), Failure> {
    let (export, withheld) = capture::snapshot(
        cmd.amem_home.as_deref().expect("clap requires --amem-home"),
        cmd.amem_project
            .as_deref()
            .expect("clap requires --amem-project"),
        session,
        cmd.machine_id.as_deref(),
        policy,
    )?;
    let candidates = export.as_ref().map_or(0, |export| export.rows.len());
    let mut receipt = serde_json::json!({"uploaded": 0, "deduped": 0, "withheld": 0});
    let mut deferred = false;
    if let (Some(export), Some(client)) = (export, client) {
        let bytes = capture::encode_upload(&export)?;
        let url = client.url("/v1/ingest/amem/capture")?;
        match client.post(url, bytes).await {
            Ok(result) => receipt = result,
            Err(ApiError::Unreachable) if cmd.fail_open => deferred = true,
            Err(error) => return Err(push_failure(error)),
        }
    }
    receipt["withheldCapture"] = serde_json::json!(withheld);
    receipt["candidates"] = serde_json::json!(candidates);
    receipt["dryRun"] = serde_json::json!(cmd.dry_run);
    receipt["deferred"] = serde_json::json!(deferred);
    output(
        cli,
        "Finished-session capture",
        &receipt,
        &[
            ("Candidates", candidates.to_string()),
            ("Uploaded", receipt["uploaded"].to_string()),
            ("Withheld locally", withheld.to_string()),
        ],
    )
}

pub async fn run(cli: &Cli, cmd: &PushCommand) -> Result<(), Failure> {
    if cmd.machine_id.as_deref().is_some_and(|id| !valid_id(id)) {
        return Err(Failure::new(
            "could not push",
            "machine ID is invalid",
            "Supply a valid --machine-id.",
        ));
    }
    let policy = match &cmd.policy_file {
        Some(path) if !path.is_file() => {
            return Err(Failure::new(
                "could not push",
                "screening policy file is unavailable",
                "Supply a readable file with --policy-file.",
            ));
        }
        Some(path) => asrv_server::ingest::load_screen_policy(path).map_err(|why| {
            Failure::new(
                "could not push",
                why,
                "Check the screening policy JSON and literals in --policy-file.",
            )
        })?,
        None => ScreenPolicy::default(),
    };
    let attribution = [
        cmd.machine_id.as_deref().filter(|_| {
            cmd.capture_session.is_some()
                || cmd.arev
                || cmd.adec
                || cmd.ares.is_some()
                || cmd.ahub.is_some()
        }),
        cmd.amem_project
            .as_deref()
            .filter(|_| cmd.capture_session.is_some()),
        cmd.capture_session.as_deref(),
        cmd.arev_project.as_deref(),
        cmd.adec_project.as_deref(),
    ];
    if !attribution
        .into_iter()
        .flatten()
        .all(|value| screen_envelope(&[value], &policy))
    {
        return Err(envelope_failure());
    }

    let client = if cmd.dry_run {
        None
    } else {
        Some(ApiClient::new(&cmd.connection)?)
    };

    if let Some(session) = &cmd.capture_session {
        return push_capture(cli, cmd, session, &policy, client.as_ref()).await;
    }
    let mut counts = IngestCounts::default();
    let mut deferred = false;
    let mut candidates = 0;
    let mut skipped_sessionless = 0;
    let mut withheld = 0;
    let mut removed = 0;
    if let Some((home, project)) = cmd.amem_home.as_deref().zip(cmd.amem_project.as_deref()) {
        let scope = cmd
            .amem_reconcile
            .then(|| asrv_storage::AmemReconcileScope {
                machine_id: cmd
                    .machine_id
                    .clone()
                    .expect("clap requires a machine ID for reconciliation"),
                project_id: project.into(),
            });
        let (push, result) = amem::push(
            client.as_ref(),
            home,
            project,
            scope.as_ref(),
            &policy,
            &mut counts,
        )
        .await?;
        candidates += push.candidates;
        skipped_sessionless = push.skipped_sessionless;
        withheld = push.withheld;
        match result {
            Ok(count) => removed = count,
            Err(ApiError::Unreachable) if cmd.fail_open => deferred = true,
            Err(error) => return Err(push_failure(error)),
        }
    }
    let mut arev_push = None;
    if let Some(project) = cmd
        .arev_project
        .as_deref()
        .filter(|_| cmd.arev && !deferred)
    {
        let machine = cmd
            .machine_id
            .as_deref()
            .expect("clap requires a machine ID");
        let (push, result) =
            arev::push(client.as_ref(), machine, project, &policy, &mut counts).await?;
        candidates += push.candidates;
        if let Some(gap) = &push.gap {
            eprintln!(
                "arev export gap: incomplete={}, skipped={}, unread={}; rows were sent and the cursor was kept, so the next push reads this range again.",
                gap.incomplete,
                gap.skipped,
                gap.unread.len()
            );
        }
        arev_push = Some(push);
        match result {
            Ok(()) => {}
            Err(ApiError::Unreachable) if cmd.fail_open => deferred = true,
            Err(error) => return Err(push_failure(error)),
        }
    }
    let mut adec_push = None;
    if let Some(project) = cmd
        .adec_project
        .as_deref()
        .filter(|_| cmd.adec && !deferred)
    {
        let machine = cmd
            .machine_id
            .as_deref()
            .expect("clap requires a machine ID");
        let (push, result) =
            adec::push(client.as_ref(), machine, project, &policy, &mut counts).await?;
        candidates += push.candidates;
        if let Some(gap) = &push.gap {
            eprintln!(
                "adec export gap: incomplete={}, tornLines={}, invalidRows={}; agent-decide skipped those lines permanently, so the cursor still advanced past them. A trailing unterminated line is read on the next push.",
                gap.incomplete, gap.torn_lines, gap.invalid_rows
            );
        }
        adec_push = Some(push);
        match result {
            Ok(()) => {}
            Err(ApiError::Unreachable) if cmd.fail_open => deferred = true,
            Err(error) => return Err(push_failure(error)),
        }
    }
    let mut ares_push = None;
    if let Some(dir) = cmd.ares.as_deref().filter(|_| !deferred) {
        let machine = cmd
            .machine_id
            .as_deref()
            .expect("clap requires a machine ID");
        let (push, result) = ares::push(
            client.as_ref(),
            machine,
            dir,
            cmd.ares_refresh,
            cmd.policy_file.is_some(),
            &policy,
            &mut counts,
        )
        .await?;
        candidates += push.candidates;
        if let Some(gap) = &push.gap {
            eprintln!(
                "ares stream gap: incomplete={}, missingTrailer={}; nothing was sent and the cursor was kept, so the next push reads the study again.",
                gap.incomplete, gap.missing_trailer
            );
        }
        ares_push = Some(push);
        match result {
            Ok(()) => {}
            Err(ApiError::Unreachable) if cmd.fail_open => deferred = true,
            Err(error) => return Err(push_failure(error)),
        }
    }
    let mut ahub_push = None;
    if let Some(dir) = cmd.ahub.as_deref().filter(|_| !deferred) {
        let machine = cmd
            .machine_id
            .as_deref()
            .expect("clap requires a machine ID");
        let (push, result) =
            ahub::push(client.as_ref(), machine, dir, &policy, &mut counts).await?;
        candidates += push.candidates;
        if let Some(gap) = &push.gap {
            if gap.kept {
                eprintln!(
                    "ahub export gap: reason={}; the export could not be read completely, so the cursor was kept and the next push reads this range again.",
                    gap.reason
                );
            } else {
                eprintln!(
                    "ahub export gap: reason={}; agent-hub no longer holds those events, so the cursor moved past them.",
                    gap.reason
                );
            }
        }
        ahub_push = Some(push);
        match result {
            Ok(()) => {}
            Err(ApiError::Unreachable) if cmd.fail_open => deferred = true,
            Err(error) => return Err(push_failure(error)),
        }
    }
    let mut vault_ids = std::collections::HashSet::new();
    for spec in &cmd.vmem_vault {
        if deferred {
            break;
        }
        let Some((vault, dir)) = spec
            .split_once(':')
            .filter(|(vault, dir)| valid_id(vault) && !dir.is_empty())
        else {
            return Err(failed("expected ID:DIR for --vmem-vault"));
        };
        if !vault_ids.insert(vault) {
            return Err(failed("vault IDs must be unique per invocation"));
        }
        let items = snapshot(Path::new(dir), &policy, &mut counts)?;
        candidates += items.len();
        if let Some(client) = &client {
            match send(
                client,
                cmd.machine_id
                    .as_deref()
                    .expect("vmem requires a machine ID"),
                vault,
                items,
                &mut counts,
            )
            .await?
            {
                Ok(()) => {}
                Err(ApiError::Unreachable) if cmd.fail_open => {
                    deferred = true;
                    break;
                }
                Err(error) => return Err(push_failure(error)),
            }
        }
    }
    let mut result = serde_json::to_value(&counts).expect("counts are JSON integers");
    result["candidates"] = serde_json::json!(candidates);
    result["dryRun"] = serde_json::json!(cmd.dry_run);
    result["deferred"] = serde_json::json!(deferred);
    if cmd.amem_reconcile {
        result["reconciledRemoved"] = serde_json::json!(removed);
    }
    if cmd.amem_home.is_some() {
        result["skippedSessionless"] = serde_json::json!(skipped_sessionless);
        result["withheldAmem"] = serde_json::json!(withheld);
    }
    if let Some(push) = &arev_push {
        result["arevPages"] = serde_json::json!(push.pages);
        result["arevCursorAdvanced"] = serde_json::json!(push.cursor_advanced);
        result["arevGap"] = serde_json::to_value(&push.gap).expect("gap is JSON");
    }
    if let Some(push) = &adec_push {
        result["adecCursorAdvanced"] = serde_json::json!(push.cursor_advanced);
        result["adecGap"] = serde_json::to_value(&push.gap).expect("gap is JSON");
    }
    if let Some(push) = &ares_push {
        result["aresRemoved"] = serde_json::json!(push.removed);
        result["aresUnchanged"] = serde_json::json!(push.unchanged);
        result["aresCursorAdvanced"] = serde_json::json!(push.cursor_advanced);
        result["aresGap"] = serde_json::to_value(&push.gap).expect("gap is JSON");
    }
    if let Some(push) = &ahub_push {
        result["ahubProjectId"] = serde_json::json!(push.project_id);
        result["ahubPages"] = serde_json::json!(push.pages);
        result["ahubCursorAdvanced"] = serde_json::json!(push.cursor_advanced);
        result["ahubGap"] = serde_json::to_value(&push.gap).expect("gap is JSON");
    }
    let mut fields = vec![
        ("Candidates", candidates.to_string()),
        ("Uploaded", counts.uploaded.to_string()),
        ("Deduped", counts.deduped.to_string()),
        ("Dropped secrets", counts.dropped_secret.to_string()),
        ("Dropped paths", counts.dropped_deny_path.to_string()),
        ("Dropped PII", counts.dropped_pii.to_string()),
        ("Queued embeddings", counts.queued_embeddings.to_string()),
    ];
    if cmd.amem_reconcile {
        fields.push(("Withdrawn amem entries", removed.to_string()));
    }
    if counts.blocked_purged > 0 {
        fields.push((
            "Blocked purged revisions",
            counts.blocked_purged.to_string(),
        ));
    }
    if let Some(push) = &arev_push {
        fields.push((
            "Arev cursor",
            if push.gap.is_some() {
                "kept (export gap)".into()
            } else if push.cursor_advanced {
                "advanced".into()
            } else {
                "unchanged".into()
            },
        ));
    }
    if let Some(push) = &adec_push {
        fields.push((
            "Adec cursor",
            match (push.cursor_advanced, push.gap.is_some()) {
                (true, true) => "advanced (export skipped lines)".into(),
                (true, false) => "advanced".into(),
                (false, true) => "unchanged (export skipped lines)".into(),
                (false, false) => "unchanged".into(),
            },
        ));
    }
    if let Some(push) = &ares_push {
        fields.push(("Removed ares rows", push.removed.to_string()));
        fields.push((
            "Ares cursor",
            if push.gap.is_some() {
                "kept (stream gap)".into()
            } else if push.unchanged {
                "unchanged (study unchanged)".into()
            } else if push.cursor_advanced {
                "advanced".into()
            } else {
                "unchanged".into()
            },
        ));
    }
    if let Some(push) = &ahub_push {
        fields.push((
            "Ahub cursor",
            match (&push.gap, push.cursor_advanced) {
                (Some(gap), _) if gap.kept => "kept (export gap)".into(),
                (Some(_), _) => "advanced (past a lost range)".into(),
                (None, true) => "advanced".into(),
                (None, false) => "unchanged".into(),
            },
        ));
    }
    if cmd.amem_home.is_some() {
        fields.push(("Skipped sessionless", skipped_sessionless.to_string()));
        fields.push(("Withheld by amem", withheld.to_string()));
    }
    output(
        cli,
        if cmd.dry_run {
            "Push preview"
        } else if deferred {
            "Push deferred"
        } else {
            "Push complete"
        },
        &result,
        &fields,
    )
}

async fn send(
    client: &ApiClient,
    machine: &str,
    vault: &str,
    items: Vec<VmemSnapshot>,
    counts: &mut IngestCounts,
) -> Result<Result<(), ApiError>, Failure> {
    let mut url = client.url("/v1/ingest/cursors")?;
    url.query_pairs_mut()
        .append_pair("machineId", machine)
        .append_pair("vaultId", vault);
    let state: CursorState = match client.get(url).await {
        Ok(state) => state,
        Err(error) => return Ok(Err(error)),
    };
    let revision = state
        .cursors
        .iter()
        .find(|entry| entry.stream == "vmem" && entry.scope_id == vault)
        .map_or(0, |entry| entry.revision);
    let manifest = items.iter().map(|item| item.stem.clone()).collect();
    let mut bundle = VmemBundle {
        machine_id: machine.into(),
        vault_id: vault.into(),
        stream_revision: revision,
        full_manifest: false,
        manifest_stems: None,
        items: Vec::new(),
    };
    let upload = client.url("/v1/ingest/vmem")?;
    let mut batches = Vec::new();
    // Leave room for the batch envelope and separators without repeatedly
    // serializing the full batch as each candidate is appended.
    let mut bytes = 1024;
    for item in items {
        if state.hashes.get(&item.stem) == Some(&item.content_sha256) {
            counts.deduped += 1;
            continue;
        }
        let size = serde_json::to_vec(&item)
            .map_err(|_| failed("could not encode snapshot"))?
            .len()
            + 1;
        if size > MAX_INGEST_BYTES - 1024 {
            return Err(failed("a snapshot exceeds the upload bound"));
        }
        if bundle.items.len() == MAX_INGEST_ITEMS || size + bytes > MAX_INGEST_BYTES {
            batches.push(std::mem::take(&mut bundle.items));
            bytes = 1024;
        }
        bytes += size;
        bundle.items.push(item);
    }
    if !bundle.items.is_empty() {
        batches.push(std::mem::take(&mut bundle.items));
    }
    // Preflight the complete manifest before posting any part.
    bundle.full_manifest = true;
    bundle.manifest_stems = Some(manifest);
    let manifest_body = encode(&bundle)?;
    if manifest_body.len() + 20 > MAX_INGEST_BYTES {
        return Err(failed("vault manifest exceeds the upload bound"));
    }
    let manifest = bundle.manifest_stems.take();
    bundle.full_manifest = false;
    batches.push(Vec::new());
    let total = batches.len();
    for (index, items) in batches.into_iter().enumerate() {
        bundle.stream_revision = bundle
            .stream_revision
            .checked_add(1)
            .ok_or_else(|| failed("cursor cannot advance"))?;
        bundle.items = items;
        if index + 1 == total {
            bundle.full_manifest = true;
            bundle.manifest_stems = manifest.clone();
        }
        let report: IngestCounts = match client.post(upload.clone(), encode(&bundle)?).await {
            Ok(report) => report,
            Err(error) => return Ok(Err(error)),
        };
        add_counts(counts, &report);
    }
    Ok(Ok(()))
}

fn add_counts(counts: &mut IngestCounts, report: &IngestCounts) {
    counts.uploaded += report.uploaded;
    counts.deduped += report.deduped;
    counts.dropped_secret += report.dropped_secret;
    counts.dropped_deny_path += report.dropped_deny_path;
    counts.dropped_pii += report.dropped_pii;
    counts.queued_embeddings += report.queued_embeddings;
    counts.blocked_purged += report.blocked_purged;
}

fn encode(bundle: &VmemBundle) -> Result<Vec<u8>, Failure> {
    let body = serde_json::to_vec(bundle).map_err(|_| failed("could not encode bundle"))?;
    if body.len() > MAX_INGEST_BYTES {
        return Err(failed("bundle exceeds the upload bound"));
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, Write},
        net::{TcpListener, TcpStream},
        time::Duration,
    };

    use serde_json::{Value, json};

    use super::*;

    fn exchange(listener: &TcpListener, status: &str, reply: impl FnOnce(&str, Value) -> Value) {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = BufReader::new(&mut stream);
        let mut line = String::new();
        request.read_line(&mut line).unwrap();
        let path = line.split_ascii_whitespace().nth(1).unwrap().to_owned();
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
        let body = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        };
        send_reply(request.into_inner(), status, reply(&path, body));
    }

    fn send_reply(stream: &mut TcpStream, status: &str, value: Value) {
        let body = value.to_string();
        write!(stream, "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
    }

    #[tokio::test]
    async fn vault_push_retries_partial_batches_with_a_final_manifest() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let hash = format!("{:x}", Sha256::digest("fixture"));
        let items = || {
            (0..=MAX_INGEST_ITEMS)
                .map(|index| VmemSnapshot {
                    stem: format!("note-{index:03}"),
                    content_sha256: hash.clone(),
                    body: "fixture".into(),
                    updated: None,
                    frontmatter: None,
                    privacy_tier: WirePrivacy::Private,
                })
                .collect()
        };
        let saved_hash = hash.clone();
        let server = std::thread::spawn(move || {
            let assert_batch =
                |path: &str, body: &Value, revision: u64, count: usize, final_batch: bool| {
                    assert_eq!(path, "/v1/ingest/vmem");
                    assert_eq!(body["streamRevision"], revision);
                    assert_eq!(body["items"].as_array().unwrap().len(), count);
                    assert_eq!(body["fullManifest"], final_batch);
                    if !final_batch {
                        assert!(body["manifestStems"].is_null());
                    }
                };
            let counts = |uploaded| {
                json!({"uploaded":uploaded,"deduped":0,
                "droppedSecret":0,"droppedDenyPath":0,"droppedPii":0,"queuedEmbeddings":0})
            };
            exchange(&listener, "200 OK", |path, _| {
                assert_eq!(path, "/v1/ingest/cursors?machineId=machine&vaultId=vault");
                json!({"cursors":[],"hashes":{}})
            });
            exchange(&listener, "200 OK", |path, body| {
                assert_batch(path, &body, 1, MAX_INGEST_ITEMS, false);
                assert_eq!(body["items"][0]["stem"], "note-000");
                counts(MAX_INGEST_ITEMS)
            });
            exchange(&listener, "409 Conflict", |path, body| {
                assert_batch(path, &body, 2, 1, false);
                json!({"error":"revision_conflict"})
            });
            exchange(&listener, "200 OK", |path, _| {
                assert_eq!(path, "/v1/ingest/cursors?machineId=machine&vaultId=vault");
                let hashes: serde_json::Map<String, Value> = (0..MAX_INGEST_ITEMS)
                    .map(|index| (format!("note-{index:03}"), json!(saved_hash)))
                    .collect();
                json!({"cursors":[{"stream":"vmem","scopeId":"vault","revision":1}],"hashes":hashes})
            });
            exchange(&listener, "200 OK", |path, body| {
                assert_batch(path, &body, 2, 1, false);
                assert_eq!(body["items"][0]["stem"], "note-500");
                counts(1)
            });
            exchange(&listener, "200 OK", |path, body| {
                assert_batch(path, &body, 3, 0, true);
                let stems: Vec<_> = (0..=MAX_INGEST_ITEMS)
                    .map(|index| format!("note-{index:03}"))
                    .collect();
                assert_eq!(body["manifestStems"], json!(stems));
                counts(0)
            });
        });

        let client = ApiClient::new(&ConnectionArgs {
            endpoint,
            token_file: None,
            access: Default::default(),
        })
        .unwrap_or_else(|failure| panic!("{}", failure.why));
        let mut first_counts = IngestCounts::default();
        let result = send(&client, "machine", "vault", items(), &mut first_counts)
            .await
            .unwrap_or_else(|failure| panic!("{}", failure.why));
        let Err(ApiError::Response {
            status: 409,
            code: Some(code),
            ..
        }) = result
        else {
            panic!("expected the server's revision conflict");
        };
        assert_eq!(code, "revision_conflict");
        assert_eq!(first_counts.uploaded, MAX_INGEST_ITEMS);
        let mut retry_counts = IngestCounts::default();
        assert!(
            send(&client, "machine", "vault", items(), &mut retry_counts)
                .await
                .unwrap_or_else(|failure| panic!("{}", failure.why))
                .is_ok()
        );
        assert_eq!(retry_counts.uploaded, 1);
        assert_eq!(retry_counts.deduped, MAX_INGEST_ITEMS);
        server.join().unwrap();
    }
}

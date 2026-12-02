use std::{
    fs,
    io::{self, Read},
    path::Path,
};

use asrv_index::ScreenPolicy;
use asrv_server::ingest::{
    CursorState, IngestCounts, MAX_INGEST_BYTES, MAX_INGEST_ITEMS, VmemBundle, VmemSnapshot,
    WirePrivacy, screen_snapshot, valid_id,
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
    machine_id: String,
    #[arg(long, required = true, value_name = "ID:DIR")]
    vmem_vault: Vec<String>,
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

pub async fn run(cli: &Cli, cmd: &PushCommand) -> Result<(), Failure> {
    if !valid_id(&cmd.machine_id) {
        return Err(failed("machine ID is invalid"));
    }
    let policy = match &cmd.policy_file {
        Some(path) if !path.is_file() => {
            return Err(failed("screening policy file is unavailable"));
        }
        Some(path) => asrv_server::ingest::load_screen_policy(path)
            .map_err(|_| failed("invalid screening policy"))?,
        None => ScreenPolicy::default(),
    };
    let client = if cmd.dry_run {
        None
    } else {
        Some(ApiClient::new(&cmd.connection)?)
    };
    let mut counts = IngestCounts::default();
    let mut deferred = false;
    let mut candidates = 0;
    let mut vault_ids = std::collections::HashSet::new();
    for spec in &cmd.vmem_vault {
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
            match send(client, &cmd.machine_id, vault, items, &mut counts).await? {
                Ok(()) => {}
                Err(ApiError::Unreachable) if cmd.fail_open => {
                    deferred = true;
                    break;
                }
                Err(error) => return Err(error.failure()),
            }
        }
    }
    let mut result = serde_json::to_value(&counts).expect("counts are JSON integers");
    result["candidates"] = serde_json::json!(candidates);
    result["dryRun"] = serde_json::json!(cmd.dry_run);
    result["deferred"] = serde_json::json!(deferred);
    output(
        cli,
        if cmd.dry_run {
            "Vault push preview"
        } else if deferred {
            "Vault push deferred"
        } else {
            "Vault push complete"
        },
        &result,
        &[
            ("Candidates", candidates.to_string()),
            ("Uploaded", counts.uploaded.to_string()),
            ("Deduped", counts.deduped.to_string()),
            ("Dropped secrets", counts.dropped_secret.to_string()),
            ("Dropped paths", counts.dropped_deny_path.to_string()),
            ("Dropped PII", counts.dropped_pii.to_string()),
            ("Queued embeddings", counts.queued_embeddings.to_string()),
        ],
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
        counts.uploaded += report.uploaded;
        counts.deduped += report.deduped;
        counts.dropped_secret += report.dropped_secret;
        counts.dropped_deny_path += report.dropped_deny_path;
        counts.dropped_pii += report.dropped_pii;
        counts.queued_embeddings += report.queued_embeddings;
    }
    Ok(Ok(()))
}

fn encode(bundle: &VmemBundle) -> Result<Vec<u8>, Failure> {
    let body = serde_json::to_vec(bundle).map_err(|_| failed("could not encode bundle"))?;
    if body.len() > MAX_INGEST_BYTES {
        return Err(failed("bundle exceeds the upload bound"));
    }
    Ok(body)
}

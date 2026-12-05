use std::{fs, io::Write, path::PathBuf};

use asrv_storage::{
    ProposalKind, ProposalProducer, ProposalSourceRef, ProposalStatus, ProposalTarget,
};
use clap::Args;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    Failure,
    api_client::{ApiClient, ConnectionArgs},
    output_json,
};

const MAX_PAGES: usize = 100;

#[derive(Args)]
pub struct ExportCommand {
    #[command(flatten)]
    connection: ConnectionArgs,
    #[arg(long, value_parser = ["vmem"])]
    target: String,
    #[arg(long)]
    vault: String,
    #[arg(long)]
    out: PathBuf,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Proposal {
    id: i64,
    target: ProposalTarget,
    scope: String,
    kind: ProposalKind,
    status: ProposalStatus,
    origin: String,
    expected_sha: Option<String>,
    producer: ProposalProducer,
    source_refs: Vec<ProposalSourceRef>,
    payload: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    items: Vec<Proposal>,
    next_after_id: Option<i64>,
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
struct Export {
    operations: Vec<Value>,
    intake: Vec<Value>,
    skipped_assertions: usize,
    skipped_stale: usize,
}

fn invalid(why: &'static str) -> Failure {
    Failure::new(
        "could not export vmem proposals",
        why,
        "Check the vault, proposal bindings and output destination.",
    )
}

pub(super) async fn run(command: &ExportCommand) -> Result<(), Failure> {
    if !ProposalTarget::Vmem.valid_scope(&command.vault) {
        return Err(invalid("invalid --vault ID"));
    }
    if command.out.as_os_str() != "-" {
        require_empty_output(&command.out)?;
    }
    let client = ApiClient::new(&command.connection)?;
    let mut url = client.url("/v1/proposals")?;
    url.query_pairs_mut()
        .append_pair("target", &command.target)
        .append_pair("scope", &command.vault)
        .append_pair("status", "pending")
        .append_pair("limit", "50");
    let mut after_id = 0;
    let mut export = Export::default();
    let mut files = Vec::new();
    for _ in 0..MAX_PAGES {
        let mut page_url = url.clone();
        page_url
            .query_pairs_mut()
            .append_pair("afterId", &after_id.to_string());
        let page: Page = client
            .get(page_url)
            .await
            .map_err(|error| error.failure())?;
        let previous = after_id;
        for proposal in page.items {
            if proposal.id <= after_id {
                return Err(invalid("proposal page is out of order"));
            }
            after_id = proposal.id;
            let Some((suffix, value)) = export.add(&command.vault, proposal)? else {
                continue;
            };
            files.push((format!("proposal-{after_id}-{suffix}.json"), value));
        }
        match page.next_after_id {
            None => return write(command, &export, files),
            Some(next) if next == after_id && next > previous => {}
            _ => return Err(invalid("proposal pagination cursor is invalid")),
        }
    }
    Err(invalid(
        "too many proposal pages to export in one operation",
    ))
}

impl Export {
    fn add(
        &mut self,
        vault: &str,
        proposal: Proposal,
    ) -> Result<Option<(&'static str, Value)>, Failure> {
        if proposal.scope != vault
            || proposal.target != ProposalTarget::Vmem
            || proposal.origin != "model-derived"
        {
            return Err(invalid(
                "proposal is outside the requested vault or lacks provenance",
            ));
        }
        if proposal.status == ProposalStatus::Stale {
            self.skipped_stale += 1;
            return Ok(None);
        }
        if proposal.status != ProposalStatus::Pending {
            return Err(invalid("proposal has an unexpected status"));
        }
        let sha = proposal
            .expected_sha
            .as_deref()
            .filter(|sha| valid_sha(sha))
            .ok_or_else(|| invalid("proposal has no valid expectedSha"))?;
        let source = proposal
            .source_refs
            .first()
            .filter(|source| source.kind == ProposalTarget::Vmem && source.sha256 == sha)
            .ok_or_else(|| invalid("proposal has no bound vault source"))?;
        let path =
            intake_path(&source.id).ok_or_else(|| invalid("proposal source path is invalid"))?;
        let (suffix, value, output) = match proposal.kind {
            ProposalKind::Summary => {
                let text = proposal.payload["text"]
                    .as_str()
                    .filter(|text| {
                        !text.trim().is_empty()
                            && text.len() <= 4096
                            && proposal.payload["path"] == path
                    })
                    .ok_or_else(|| invalid("summary payload is invalid"))?;
                let producer = proposal.producer;
                if !valid_producer(&producer.model, &producer.version)
                    || !valid_timestamp(&producer.created_at)
                {
                    return Err(invalid("summary provenance cannot be used for vmem intake"));
                }
                (
                    "summary",
                    json!({
                        "vault":vault, "path":path, "contentHash":sha, "kind":"summary",
                        "producer":{"skill":"asrv-vmem-enrich","version":producer.version,"model":producer.model},
                        "createdAt":producer.created_at, "value":text
                    }),
                    &mut self.intake,
                )
            }
            ProposalKind::InferLink => {
                let target = proposal.payload["target"]
                    .as_str()
                    .filter(|target| writable_stem(target) && *target != source.id)
                    .ok_or_else(|| invalid("inferred link target is invalid"))?;
                if !writable_stem(&source.id)
                    || proposal.payload["path"] != path
                    || proposal.payload["expectedSha"] != sha
                    || proposal.payload["op"] != "infer-link"
                    || !proposal.source_refs.iter().any(|item| {
                        item.kind == ProposalTarget::Vmem
                            && item.id == target
                            && valid_sha(&item.sha256)
                    })
                {
                    return Err(invalid(
                        "inferred link payload does not match its source binding",
                    ));
                }
                // v0.22.0 rejects additional fields such as the stored rationale.
                (
                    "infer-link",
                    json!({"op":"infer-link","path":path,"target":target,"expectedSha":sha}),
                    &mut self.operations,
                )
            }
            ProposalKind::Assertion => {
                self.skipped_assertions += 1;
                return Ok(None);
            }
            _ => return Err(invalid("unsupported vmem proposal kind")),
        };
        output.push(value.clone());
        Ok(Some((suffix, value)))
    }
}

fn require_empty_output(path: &std::path::Path) -> Result<(), Failure> {
    let refusal = |cause| {
        Failure::new(
            "could not export vmem proposals",
            cause,
            "Choose a new or empty --out directory.",
        )
    };
    match fs::read_dir(path) {
        Ok(mut entries) => {
            if entries.next().is_some() {
                return Err(refusal("the --out directory is not empty"));
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(refusal("the --out directory could not be read")),
    }
}

fn write(
    command: &ExportCommand,
    export: &Export,
    files: Vec<(String, Value)>,
) -> Result<(), Failure> {
    if command.out.as_os_str() == "-" {
        return output_json(export);
    }
    let mut directory = fs::DirBuilder::new();
    directory.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        directory.mode(0o700);
    }
    directory
        .create(&command.out)
        .map_err(|_| invalid("could not create the export directory"))?;
    require_empty_output(&command.out)?;
    for (name, value) in files {
        let mut file = tempfile::NamedTempFile::new_in(&command.out)
            .map_err(|_| invalid("could not create an export file"))?;
        serde_json::to_writer(&mut file, &value)
            .map_err(|_| invalid("could not write an export file"))?;
        file.write_all(b"\n")
            .map_err(|_| invalid("could not finish an export file"))?;
        file.persist_noclobber(command.out.join(name))
            .map_err(|_| {
                invalid("could not publish a new export file; existing files are preserved")
            })?;
    }
    output_json(&json!({
        "operations": export.operations.len(),
        "intake": export.intake.len(),
        "skippedAssertions": export.skipped_assertions,
        "skippedStale": export.skipped_stale,
    }))
}

pub(crate) fn intake_path(stem: &str) -> Option<String> {
    let path = format!("notes/{stem}.md");
    (asrv_storage::valid_vmem_stem(stem) && path.len() <= 1024).then_some(path)
}

pub(crate) fn valid_sha(sha: &str) -> bool {
    sha.len() == 64
        && sha
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub(crate) fn valid_producer(model: &str, version: &str) -> bool {
    for (text, max) in [(model, 256), (version, 64)] {
        if text.trim().is_empty() || text.len() > max || text.chars().any(char::is_control) {
            return false;
        }
    }
    true
}

pub(crate) fn valid_timestamp(value: &str) -> bool {
    // The server emits canonical UTC timestamps with milliseconds.
    value.len() == 24
        && value.ends_with('Z')
        && value.bytes().enumerate().all(|(index, byte)| match index {
            4 | 7 => byte == b'-',
            10 => byte == b'T',
            13 | 16 => byte == b':',
            19 => byte == b'.',
            23 => byte == b'Z',
            _ => byte.is_ascii_digit(),
        })
}

fn writable_stem(stem: &str) -> bool {
    let mut bytes = stem.bytes();
    stem.len() <= 191
        && bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proposal_outputs_match_pinned_vmem_fixture() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/vault-mem-v0.22.0.json"
        ))
        .unwrap();
        let summary = &fixture["summary"];
        let sha = &summary["contentHash"];
        let base = json!({
            "id":1,"target":"vmem","scope":"vault","kind":"summary","status":"pending",
            "origin":"model-derived","expectedSha":sha,
            "producer":{"provider":"fixture","model":"served-model","version":"1",
                "promptSha256":"a".repeat(64),"createdAt":summary["createdAt"]},
            "sourceRefs":[{"kind":"vmem","id":"source","sha256":sha}],
            "payload":{"path":"notes/source.md","text":summary["value"]},
        });
        let mut output = Export::default();
        let summary = output
            .add("vault", serde_json::from_value(base.clone()).unwrap())
            .unwrap_or_else(|error| panic!("{}", error.why))
            .unwrap()
            .1;
        assert_eq!(summary, fixture["summary"]);

        let mut link = base;
        link["kind"] = json!("infer-link");
        link["sourceRefs"].as_array_mut().unwrap().push(json!({
            "kind":"vmem","id":"target","sha256":"b".repeat(64),
        }));
        link["payload"] = fixture["operation"].clone();
        link["payload"]["rationale"] = json!("Related notes");
        let operation = output
            .add("vault", serde_json::from_value(link).unwrap())
            .unwrap_or_else(|error| panic!("{}", error.why))
            .unwrap()
            .1;
        assert_eq!(operation, fixture["operation"]);
    }
}

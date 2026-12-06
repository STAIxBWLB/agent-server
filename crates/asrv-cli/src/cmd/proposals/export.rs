#[path = "export/amem.rs"]
mod amem;

use std::{collections::BTreeSet, fs, io::Write, path::PathBuf};

use asrv_storage::{
    ProposalKind, ProposalPrivacyTier, ProposalProducer, ProposalSourceRef, ProposalStatus,
    ProposalTarget, VmemAssertion,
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
    #[arg(long, value_parser = ["vmem", "amem"])]
    target: String,
    #[arg(long, required_if_eq("target", "vmem"), conflicts_with_all = ["scope", "amem_home", "after_id"])]
    vault: Option<String>,
    #[arg(long, visible_alias = "project", required_if_eq("target", "amem"))]
    scope: Option<String>,
    #[arg(long, required_if_eq("target", "amem"))]
    amem_home: Option<PathBuf>,
    #[arg(long, value_parser = clap::value_parser!(i64).range(0..))]
    after_id: Option<i64>,
    #[arg(long)]
    out: PathBuf,
    /// Export a reviewed pending assertion by proposal ID. Repeat for each selected assertion.
    #[arg(long, requires = "evidence_prefix", value_parser = clap::value_parser!(i64).range(1..))]
    assertion: Vec<i64>,
    /// Workspace-relative vault directory for evidence paths.
    #[arg(long, requires = "assertion")]
    evidence_prefix: Option<String>,
    /// Declare a subject that does not exist in the vault journal. Repeat for each new subject.
    #[arg(long, requires = "assertion")]
    declare: Vec<String>,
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
    entry_id: Option<String>,
    privacy_tier: Option<ProposalPrivacyTier>,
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
    if command.target == "amem" {
        return amem::run(command).await;
    }
    let vault = command.vault.as_deref().expect("clap requires --vault");
    if !ProposalTarget::Vmem.valid_scope(vault) {
        return Err(invalid("invalid --vault ID"));
    }
    let prefix = command.evidence_prefix.as_deref().unwrap_or_default();
    if !command.assertion.is_empty() && !valid_evidence_prefix(prefix) {
        return Err(Failure::new(
            "could not export vmem proposals",
            "invalid --evidence-prefix",
            "Pass a workspace-relative vault directory without absolute paths, dot segments or the reserved leading work/ alias.",
        ));
    }
    if command
        .declare
        .iter()
        .any(|subject| !VmemAssertion::valid_subject(subject))
    {
        return Err(Failure::new(
            "could not export vmem proposals",
            "invalid --declare subject",
            "Use a subject such as s:example with the lowercase assertion ID syntax.",
        ));
    }
    let mut assertions: BTreeSet<_> = command.assertion.iter().copied().collect();
    let mut declarations: BTreeSet<_> = command.declare.iter().cloned().collect();
    if command.out.as_os_str() != "-" {
        require_empty_output(&command.out)?;
    }
    let client = ApiClient::new(&command.connection)?;
    let mut url = client.url("/v1/proposals")?;
    url.query_pairs_mut()
        .append_pair("target", &command.target)
        .append_pair("scope", vault)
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
            let (suffix, value) = if assertions.remove(&after_id) {
                (
                    "fact",
                    export.add_fact(vault, proposal, prefix, &mut declarations)?,
                )
            } else if let Some(result) = export.add(vault, proposal)? {
                result
            } else {
                continue;
            };
            files.push((format!("proposal-{after_id}-{suffix}.json"), value));
        }
        match page.next_after_id {
            None if assertions.is_empty() => return write(command, &export, files),
            None => {
                return Err(invalid(
                    "a named assertion is not pending in the requested vault",
                ));
            }
            Some(next) if next == after_id && next > previous => {}
            _ => return Err(invalid("proposal pagination cursor is invalid")),
        }
    }
    Err(invalid(
        "too many proposal pages to export in one operation",
    ))
}

impl Export {
    fn add_fact(
        &mut self,
        vault: &str,
        proposal: Proposal,
        prefix: &str,
        declarations: &mut BTreeSet<String>,
    ) -> Result<Value, Failure> {
        if proposal.scope != vault
            || proposal.target != ProposalTarget::Vmem
            || proposal.origin != "model-derived"
            || proposal.kind != ProposalKind::Assertion
        {
            return Err(invalid(
                "a named proposal is not an assertion of the requested vault",
            ));
        }
        if proposal.status != ProposalStatus::Pending {
            return Err(invalid("a named assertion is stale or no longer pending"));
        }
        let sha = proposal
            .expected_sha
            .as_deref()
            .filter(|sha| valid_sha(sha))
            .ok_or_else(|| invalid("assertion has no valid expectedSha"))?;
        let source = proposal
            .source_refs
            .first()
            .filter(|source| source.kind == ProposalTarget::Vmem && source.sha256 == sha)
            .ok_or_else(|| invalid("assertion has no bound vault source"))?;
        let path =
            intake_path(&source.id).ok_or_else(|| invalid("assertion source path is invalid"))?;
        let evidence_source = format!("{prefix}/{path}");
        if evidence_source.len() > 512 {
            return Err(invalid(
                "assertion evidence source exceeds the vault-mem limit",
            ));
        }
        let assertion: VmemAssertion = serde_json::from_value(proposal.payload)
            .map_err(|_| invalid("assertion payload fields are invalid"))?;
        if assertion.expected_sha != sha {
            return Err(invalid(
                "assertion payload hash does not match its source binding",
            ));
        }
        if !assertion.validate() {
            return Err(invalid(
                "assertion subject, relation, value, date or quote is invalid",
            ));
        }
        let from = assertion
            .valid_from
            .as_deref()
            .ok_or_else(|| invalid("assertion is missing validFrom"))?;
        let producer = proposal.producer;
        if !valid_producer(&producer.model, &producer.version)
            || producer.model.len() > 200
            || !valid_timestamp(&producer.created_at)
        {
            return Err(invalid(
                "assertion provenance cannot be used for vmem intake",
            ));
        }
        let mut ops = Vec::new();
        if declarations.remove(&assertion.subject) {
            ops.push(json!({"op":"declare","subject":assertion.subject}));
        }
        // The pinned consumer resolves this workspace-relative path and rechecks the quote.
        ops.push(json!({
            "op":"assert","subject":assertion.subject,"relation":assertion.relation,
            "value":assertion.value,"kind":"state","from":from,"to":"open",
            "evidence":[{"source":evidence_source,"sha256":sha,"quote":assertion.evidence_quote}],
        }));
        let fact = json!({
            "vault":vault,"path":path,"contentHash":sha,"kind":"fact",
            "producer":{"skill":"asrv-vmem-enrich","version":producer.version,"model":producer.model},
            "createdAt":producer.created_at,"value":ops,
        });
        self.intake.push(fact.clone());
        Ok(fact)
    }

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

fn valid_evidence_prefix(value: &str) -> bool {
    // v0.22.1 strips a leading "work/" alias and interprets a leading scheme
    // as an external reference. Accept only paths the evidence parser preserves.
    let Some(first) = value.split('/').next() else {
        return false;
    };
    value.len() <= 512
        && first != "work"
        && !first.contains(':')
        && value == value.trim()
        && !value.contains('\\')
        && !value.chars().any(char::is_control)
        && !value.split('/').any(|part| matches!(part, "" | "." | ".."))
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

#[cfg(test)]
mod fact_tests {
    use super::*;

    fn fixture() -> Value {
        serde_json::from_str(include_str!(
            "../../../tests/fixtures/vault-mem-v0.22.1-fact.json"
        ))
        .unwrap()
    }

    fn candidate(fact: &Value) -> Value {
        let sha = &fact["contentHash"];
        json!({
            "id":7,"target":"vmem","scope":"fixture","kind":"assertion","status":"pending",
            "origin":"model-derived","expectedSha":sha,
            "producer":{"provider":"fixture","model":fact["producer"]["model"],"version":"1",
                "promptSha256":"a".repeat(64),"createdAt":fact["createdAt"]},
            "sourceRefs":[{"kind":"vmem","id":"alpha","sha256":sha}],
            "payload":{"subject":"s:alpha","relation":"status","value":"active",
                "validFrom":"2026-01","evidenceQuote":"The project is active.","expectedSha":sha},
        })
    }

    #[test]
    fn reviewed_fact_matches_pinned_vmem_intake_fixture() {
        let fixture = fixture();
        let fact = &fixture["fact"];
        let mut export = Export::default();
        let proposal = || serde_json::from_value(candidate(fact)).unwrap();
        assert!(
            export
                .add("fixture", proposal())
                .unwrap_or_else(|e| panic!("{}", e.why))
                .is_none()
        );
        assert_eq!(export.skipped_assertions, 1);
        assert!(export.intake.is_empty());

        let mut declare = BTreeSet::from(["s:alpha".into()]);
        let selected = export
            .add_fact("fixture", proposal(), "vault", &mut declare)
            .unwrap_or_else(|e| panic!("{}", e.why));
        assert_eq!(&selected, fact);
        assert_eq!(fixture["evidenceStatus"], "verified");
        assert_eq!(export.intake.as_slice(), std::slice::from_ref(fact));
        assert!(declare.is_empty());
        let without_declare = export
            .add_fact("fixture", proposal(), "vault", &mut declare)
            .unwrap_or_else(|e| panic!("{}", e.why));
        assert_eq!(without_declare["value"], json!([fact["value"][1]]));
    }

    #[test]
    fn reviewed_fact_rejects_wrong_vault_stale_and_legacy_invalid_fields() {
        let fixture = fixture();
        let base = candidate(&fixture["fact"]);
        for (field, value) in [
            ("subject", json!("alpha")),
            ("relation", json!("status.invalid")),
            ("validFrom", json!("2026-02-29")),
            ("validFrom", Value::Null),
            ("evidenceQuote", json!("")),
            ("evidenceQuote", json!("x".repeat(2049))),
            ("expectedSha", json!("d".repeat(64))),
        ] {
            let mut proposal = base.clone();
            proposal["payload"][field] = value;
            let mut export = Export::default();
            assert!(
                export
                    .add_fact(
                        "fixture",
                        serde_json::from_value(proposal).unwrap(),
                        "vault",
                        &mut BTreeSet::new()
                    )
                    .is_err(),
                "{field}"
            );
            assert!(export.intake.is_empty());
        }
        for (field, value) in [("scope", "wrong"), ("status", "stale"), ("kind", "summary")] {
            let mut proposal = base.clone();
            proposal[field] = json!(value);
            assert!(
                Export::default()
                    .add_fact(
                        "fixture",
                        serde_json::from_value(proposal).unwrap(),
                        "vault",
                        &mut BTreeSet::new()
                    )
                    .is_err(),
                "{field}"
            );
        }
        for prefix in [
            "",
            "/vault",
            "vault/",
            "a//b",
            ".",
            "..",
            "a/../b",
            "a/./b",
            "C:\\vault",
            "C:/vault",
            "https://example.test/vault",
            "work/vault",
            " vault",
        ] {
            assert!(!valid_evidence_prefix(prefix), "{prefix}");
        }
        assert!(valid_evidence_prefix("vaults/연구 노트"));
    }
}

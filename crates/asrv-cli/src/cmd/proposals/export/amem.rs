use std::{collections::BTreeMap, io::Write, path::Path};

use asrv_storage::{ProposalKind, ProposalPrivacyTier, ProposalStatus, ProposalTarget};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

use super::{
    ApiClient, ExportCommand, Failure, MAX_PAGES, Page, Proposal, valid_sha, valid_timestamp,
};
use crate::push::amem::read_command;

const AMEM_VERSION: &[u8] = b"amem 0.53.0";
const MAX_ROWS: usize = 128;
const MAX_BYTES: usize = 256 * 1024;

fn invalid(why: &'static str) -> Failure {
    Failure::new(
        "could not export amem proposals",
        why,
        "Run from the requested project with agent-mem v0.53.0 and the intended --amem-home.",
    )
}

fn amem(home: &Path, args: &[&str], limit: usize) -> Result<Vec<u8>, Failure> {
    read_command(home, args, limit).map_err(|_| invalid("the read-only amem command failed"))
}

#[derive(Deserialize)]
struct ShowRow {
    id: String,
    found: bool,
    revision: Option<String>,
    view: Option<Value>,
}

type Refusal = &'static str;

fn bounded(value: &str, max: usize) -> bool {
    !value.trim().is_empty() && value.len() <= max && !value.contains(char::from(0))
}

fn valid_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn tier(proposal: &Proposal) -> Result<ProposalPrivacyTier, Refusal> {
    match proposal.privacy_tier {
        Some(ProposalPrivacyTier::Pii) => Err("pii-tier"),
        None => Err("unknown-tier"),
        Some(tier) => Ok(tier),
    }
}

fn binding(proposal: &Proposal) -> Result<Vec<&str>, Refusal> {
    let draft = proposal;
    if draft.origin != "model-derived"
        || draft.expected_sha.is_some()
        || draft.source_refs.len() != 2
        || draft.source_refs[0].id == draft.source_refs[1].id
    {
        return Err("invalid");
    }
    let entries = draft.payload["entries"].as_array().ok_or("invalid")?;
    if entries.len() != 2 {
        return Err("invalid");
    }
    let mut ids = Vec::new();
    for source in &draft.source_refs {
        if source.kind != ProposalTarget::Amem
            || !valid_id(&source.id)
            || !valid_sha(&source.sha256)
        {
            return Err("invalid");
        }
        let entry = entries
            .iter()
            .find(|entry| entry["entryId"] == source.id)
            .ok_or("invalid")?;
        let at = entry["at"].as_str().ok_or("invalid")?;
        OffsetDateTime::parse(at, &Rfc3339).map_err(|_| "invalid")?;
        ids.push(source.id.as_str());
    }
    if !draft
        .entry_id
        .as_deref()
        .is_some_and(|id| ids.contains(&id))
    {
        return Err("invalid");
    }
    Ok(ids)
}

struct AuthoredSnapshot {
    hashes: BTreeMap<String, String>,
    withheld: u64,
}

fn authored_hashes(home: &Path, scope: &str) -> Result<AuthoredSnapshot, Failure> {
    let bytes = amem(
        home,
        &[
            "project",
            "export",
            scope,
            "--format",
            "jsonl",
            "--read-only",
        ],
        17 * 1024 * 1024,
    )?;
    let input =
        std::str::from_utf8(&bytes).map_err(|_| invalid("invalid authored export encoding"))?;
    let mut lines = input.lines();
    let trailer: Value = serde_json::from_str(
        lines
            .next_back()
            .ok_or_else(|| invalid("missing authored export trailer"))?,
    )
    .map_err(|_| invalid("invalid authored export trailer"))?;
    if trailer["schema"] != "agent-mem.project-read-only-export/v1"
        || trailer["type"] != "trailer"
        || trailer["incomplete"] != false
    {
        return Err(invalid("the authored export is incomplete"));
    }
    let withheld = trailer["withheld"]
        .as_u64()
        .ok_or_else(|| invalid("invalid authored export coverage"))?;
    let mut hashes = BTreeMap::new();
    for line in lines {
        let mut row: serde_json::Map<String, Value> =
            serde_json::from_str(line).map_err(|_| invalid("invalid authored export row"))?;
        let id = row.remove("entryId");
        let machine = row.remove("machineId");
        let sha = row.remove("contentHash");
        let id = id
            .as_ref()
            .and_then(Value::as_str)
            .filter(|id| valid_id(id))
            .ok_or_else(|| invalid("invalid authored entry ID"))?;
        let body_sha = asrv_server::ingest::amem_hash(&row, false);
        if row.get("id").and_then(Value::as_str) != Some(id)
            || row.get("machine") != machine.as_ref()
            || row.get("op").and_then(Value::as_str) != Some("note")
            || row.get("schema").and_then(Value::as_str) != Some("agent-hub.memory/v1")
            || !body_sha.starts_with(id)
            || sha.as_ref().and_then(Value::as_str)
                != Some(&asrv_server::ingest::amem_hash(&row, true))
            || hashes.insert(id.to_owned(), body_sha).is_some()
        {
            return Err(invalid("invalid authored export binding"));
        }
    }
    if trailer["exported"].as_u64() != Some(hashes.len() as u64) {
        return Err(invalid("invalid authored export coverage"));
    }
    Ok(AuthoredSnapshot { hashes, withheld })
}

fn valid_provenance(producer: &asrv_storage::ProposalProducer) -> bool {
    [&producer.provider, &producer.model, &producer.version]
        .into_iter()
        .all(|value| bounded(value, 128))
        && valid_sha(&producer.prompt_sha256)
        && valid_timestamp(&producer.created_at)
        && OffsetDateTime::parse(&producer.created_at, &Rfc3339).is_ok()
}

fn distilled_row(proposal: &Proposal) -> Result<Value, Refusal> {
    let privacy = tier(proposal)?;
    let refs = &proposal.source_refs;
    let mut ids = std::collections::BTreeSet::new();
    if proposal.origin != "model-derived"
        || proposal.expected_sha.is_some()
        || refs.is_empty()
        || refs.len() > asrv_storage::MAX_DISTILL_SOURCE_REFS
        || !valid_provenance(&proposal.producer)
        || refs.iter().any(|source| {
            source.kind != ProposalTarget::Amem
                || !valid_sha(&source.id)
                || !valid_sha(&source.sha256)
                || !ids.insert(source.id.as_str())
        })
        || !proposal
            .entry_id
            .as_deref()
            .is_some_and(|id| ids.contains(id))
    {
        return Err("invalid");
    }
    let label = proposal.kind.distilled_label().ok_or("unsupported-kind")?;
    let body = proposal.payload["text"]
        .as_str()
        .filter(|text| bounded(text, asrv_storage::MAX_DISTILL_REVIEW_TEXT_BYTES))
        .ok_or("invalid")?;
    // v0.53.0 imports untargeted candidates as kind note. Preserve the
    // candidate's original classification in its review text.
    let text = format!("{label}\n\n{body}");
    if !bounded(&text, asrv_storage::MAX_DISTILL_REVIEW_TEXT_BYTES) {
        return Err("invalid");
    }
    let identity = serde_json::to_vec(&(
        &proposal.scope,
        proposal.id,
        refs,
        &proposal.producer,
        &text,
        privacy,
    ))
    .map_err(|_| "invalid")?;
    let refs: Vec<_> = refs
        .iter()
        .map(|source| {
            json!({
                "kind": "capture", "id": source.id, "sha256": source.sha256
            })
        })
        .collect();
    Ok(json!({
        "proposalId": format!("asrv:{:x}", Sha256::digest(identity)),
        "kind": "note", "origin": "model-derived", "producer": proposal.producer,
        "sourceRefs": refs, "targets": [], "privacyTier": privacy, "text": text,
    }))
}

fn wire_row(proposal: &Proposal, views: &[ShowRow]) -> Result<Value, Refusal> {
    let privacy = tier(proposal)?;
    let draft = proposal;
    let ids = binding(proposal)?;
    let producer = &draft.producer;
    if !valid_provenance(producer) {
        return Err("invalid");
    }
    let raw_text = draft.payload["text"].as_str().ok_or("invalid")?;
    let replacement = draft.kind == ProposalKind::Supersedes;
    let kind = match draft.kind {
        ProposalKind::Consolidate => "consolidate",
        ProposalKind::Supersedes => "supersedes",
        ProposalKind::Contradicts => "contradicts",
        _ => return Err("unsupported-kind"),
    };
    let mut text = raw_text.to_owned();
    if draft.kind == ProposalKind::Contradicts {
        // The upstream row has no timestamp field. Preserve both authorship
        // timestamps in its evidence text without adding unsupported JSON keys.
        for entry in draft.payload["entries"].as_array().ok_or("invalid")? {
            let id = entry["entryId"].as_str().ok_or("invalid")?;
            let at = entry["at"].as_str().ok_or("invalid")?;
            text.push_str(&format!("\n{id} ({at})"));
        }
    }
    if !bounded(&text, 4000) || !bounded(raw_text, 4000) {
        return Err("invalid");
    }
    let mut targets = Vec::new();
    for (id, row) in ids.iter().zip(views) {
        if row.id != *id {
            return Err("invalid");
        }
        let view = row
            .view
            .as_ref()
            .filter(|_| row.found)
            .ok_or("target-unavailable")?;
        if view["id"] != *id || view["project"] != draft.scope {
            return Err("target-scope-mismatch");
        }
        let entry = draft.payload["entries"]
            .as_array()
            .and_then(|entries| entries.iter().find(|entry| entry["entryId"] == *id))
            .ok_or("invalid")?;
        if view["at"] != entry["at"] || !view.get("supersededBy").is_some_and(Value::is_null) {
            return Err("target-stale");
        }
        let revision = row
            .revision
            .as_deref()
            .filter(|sha| valid_sha(sha))
            .ok_or("invalid")?;
        if !replacement || draft.entry_id.as_deref() == Some(*id) {
            if kind != "contradicts" && view["scope"] != "project" {
                return Err("shared-replacement-target");
            }
            targets.push(json!({"id": id, "revision": revision}));
        }
    }
    if views.len() != ids.len() {
        return Err("invalid");
    }
    let identity = serde_json::to_vec(&(
        &draft.scope,
        proposal.id,
        &draft.source_refs,
        producer,
        kind,
        &text,
        privacy,
    ))
    .map_err(|_| "invalid")?;
    Ok(json!({
        "proposalId": format!("asrv:{:x}", Sha256::digest(identity)),
        "kind": kind, "origin": "model-derived", "producer": producer,
        "sourceRefs": draft.source_refs, "targets": targets, "privacyTier": privacy, "text": text,
    }))
}

pub(super) async fn run(command: &ExportCommand) -> Result<(), Failure> {
    let scope = command.scope.as_deref().expect("clap requires --scope");
    let home = command
        .amem_home
        .as_deref()
        .expect("clap requires --amem-home");
    if !ProposalTarget::Amem.valid_scope(scope)
        || scope.starts_with('-')
        || !home
            .to_str()
            .is_some_and(|path| !path.is_empty() && path.trim() == path)
        || !command.assertion.is_empty()
    {
        return Err(invalid("invalid amem export arguments"));
    }
    let client = ApiClient::new(&command.connection)?;
    let mut url = client.url("/v1/proposals")?;
    url.query_pairs_mut()
        .append_pair("target", "amem")
        .append_pair("scope", scope)
        .append_pair("status", "pending")
        .append_pair("limit", "50");
    let mut hashes = None;
    let mut after = command.after_id.unwrap_or_default();
    let mut stale = Vec::new();
    let mut next_after_id = None;
    let mut output = Vec::new();
    let mut rows = 0;
    let mut refused = BTreeMap::new();
    'pages: for page_index in 0..MAX_PAGES {
        let mut page_url = url.clone();
        page_url
            .query_pairs_mut()
            .append_pair("afterId", &after.to_string());
        let page: Page = client
            .get(page_url)
            .await
            .map_err(|error| error.failure())?;
        let previous = after;
        for proposal in page.items {
            if proposal.id <= after
                || proposal.target != ProposalTarget::Amem
                || proposal.scope != scope
            {
                return Err(invalid("invalid amem proposal page"));
            }
            let last = after;
            after = proposal.id;
            let result = if let Err(reason) = tier(&proposal) {
                Err(reason)
            } else if proposal.status != ProposalStatus::Pending {
                Err("target-stale")
            } else if proposal.kind.is_distilled() {
                distilled_row(&proposal)
            } else if let Ok(ids) = binding(&proposal) {
                if hashes.is_none() {
                    let version = amem(home, &["--version"], 256)?;
                    if version.trim_ascii() != AMEM_VERSION {
                        return Err(invalid("agent-mem must report version 0.53.0"));
                    }
                    hashes = Some(authored_hashes(home, scope)?);
                }
                let current = hashes.as_ref().expect("authored export loaded");
                if proposal
                    .source_refs
                    .iter()
                    .all(|source| current.hashes.get(&source.id) == Some(&source.sha256))
                {
                    let args = ["show"]
                        .into_iter()
                        .chain(ids)
                        .chain(["--json", "--read-only"])
                        .collect::<Vec<_>>();
                    let bytes = amem(home, &args, 256 * 1024)?;
                    let views: Vec<ShowRow> = serde_json::from_slice(&bytes)
                        .map_err(|_| invalid("invalid read-only show response"))?;
                    wire_row(&proposal, &views)
                } else if current.withheld != 0
                    && ids.iter().any(|id| !current.hashes.contains_key(*id))
                {
                    // The read-only export cannot distinguish an absent entry from one
                    // filtered by amem policy. Leave its server status pending.
                    Err("target-unavailable")
                } else {
                    Err("target-stale")
                }
            } else {
                Err("invalid")
            };
            match result {
                Err(reason) => {
                    *refused.entry(reason).or_insert(0) += 1;
                    if reason == "target-stale" {
                        stale.push(proposal.id);
                    }
                }
                Ok(row) => {
                    let mut line = serde_json::to_vec(&row)
                        .map_err(|_| invalid("could not encode a proposal"))?;
                    line.push(b'\n');
                    if rows == MAX_ROWS || output.len() + line.len() > MAX_BYTES {
                        next_after_id = Some(last);
                        break 'pages;
                    }
                    output.extend(line);
                    rows += 1;
                }
            }
        }
        match page.next_after_id {
            None => break 'pages,
            Some(next) if next == after && next > previous => {}
            _ => return Err(invalid("invalid proposal pagination cursor")),
        }
        if page_index + 1 == MAX_PAGES {
            next_after_id = Some(after);
        }
    }
    write_output(&command.out, home, &output)?;
    eprintln!(
        "{}",
        json!({"exported": rows, "refused": refused, "nextAfterId": next_after_id})
    );
    for id in stale {
        let url = client.url(&format!("/v1/proposals/{id}/ack"))?;
        let body = json!({"status": "stale"}).to_string().into_bytes();
        let result: Value = client
            .post(url, body)
            .await
            .map_err(|error| error.failure())?;
        if result["id"] != id || result["status"] != "stale" {
            return Err(invalid("invalid stale acknowledgement"));
        }
    }
    Ok(())
}

fn write_output(path: &Path, home: &Path, output: &[u8]) -> Result<(), Failure> {
    let failure = |_| invalid("could not write a new JSONL output file");
    if path.as_os_str() == "-" {
        return std::io::stdout().lock().write_all(output).map_err(failure);
    }
    let parent = path
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = parent.canonicalize().map_err(failure)?;
    let home = home
        .canonicalize()
        .map_err(|_| invalid("could not resolve the amem home"))?;
    if parent.starts_with(home) {
        return Err(invalid("the output destination is inside the amem home"));
    }
    let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(failure)?;
    temp.write_all(output).map_err(failure)?;
    temp.persist_noclobber(path)
        .map_err(|_| invalid("could not publish a new JSONL output file"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distilled_note_matches_the_pinned_importer_fixture() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/agent-mem-v0.53.0-distill.json"
        ))
        .unwrap();
        let mut expected = fixture["wire"].clone();
        let mut refs = expected["sourceRefs"].clone();
        for source in refs.as_array_mut().unwrap() {
            source["kind"] = json!("amem");
        }
        let draft = json!({
            "id": 1, "scope": fixture["project"], "kind": "contract",
            "origin": "model-derived", "target": "amem", "status": "pending",
            "privacyTier": expected["privacyTier"], "producer": expected["producer"],
            "entryId": refs[0]["id"], "sourceRefs": refs,
            "payload": {"text": "Keep fixture state local."},
        });
        let mut actual = distilled_row(&serde_json::from_value(draft).unwrap()).unwrap();
        actual.as_object_mut().unwrap().remove("proposalId");
        expected.as_object_mut().unwrap().remove("proposalId");
        assert_eq!(actual, expected);
        assert_eq!(fixture["receipt"]["imported"], 1);
    }

    #[test]
    fn matches_rows_checked_by_the_pinned_importer() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/agent-mem-v0.53.0.json"
        ))
        .unwrap();
        let entries = fixture["entries"].as_array().unwrap();
        let views = entries
            .iter()
            .map(|entry| serde_json::from_value(entry["show"].clone()).unwrap())
            .collect::<Vec<ShowRow>>();
        let source_refs = entries
            .iter()
            .map(|entry| entry["ref"].clone())
            .collect::<Vec<_>>();
        let entries = entries
            .iter()
            .map(|entry| {
                json!({
                    "entryId": entry["ref"]["id"], "at": entry["at"],
                })
            })
            .collect::<Vec<_>>();
        let mut input = json!({
            "id": 1, "target": "amem", "scope": fixture["scope"], "status": "pending",
            "origin": "model-derived", "sourceRefs": source_refs, "entryId": entries[0]["entryId"],
            "payload": { "entries": entries },
        });
        for key in ["publicRow", "privateRow"] {
            let mut expected = fixture[key].clone();
            input["kind"] = expected["kind"].clone();
            input["privacyTier"] = expected["privacyTier"].clone();
            input["producer"] = expected["producer"].clone();
            input["payload"]["text"] = if key == "publicRow" {
                fixture["evidence"].clone()
            } else {
                expected["text"].clone()
            };
            let mut actual =
                wire_row(&serde_json::from_value(input.clone()).unwrap(), &views).unwrap();
            let id = actual
                .as_object_mut()
                .unwrap()
                .remove("proposalId")
                .unwrap();
            assert!(valid_sha(
                id.as_str().unwrap().strip_prefix("asrv:").unwrap()
            ));
            expected.as_object_mut().unwrap().remove("proposalId");
            assert_eq!(actual, expected);
        }
        assert_eq!(fixture["local"]["imported"], 2);
        assert_eq!(fixture["synced"]["imported"], 1);
        assert_eq!(
            fixture["synced"]["refused"]["private-replacement-target"],
            1
        );

        let mut refused = BTreeMap::new();
        for tier in [json!("pii"), Value::Null] {
            input["privacyTier"] = tier;
            let proposal = serde_json::from_value(input.clone()).unwrap();
            let reason = wire_row(&proposal, &[]).unwrap_err();
            *refused.entry(reason).or_insert(0) += 1;
        }
        assert_eq!(json!(refused), fixture["exportRefusals"]);
    }
}

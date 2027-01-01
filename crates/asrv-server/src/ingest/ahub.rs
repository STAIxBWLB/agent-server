//! `POST /v1/ingest/ahub`: content-free hub event rows from
//! `ahub export --format jsonl --read-only` (agent-hub.events-export/v1, agent-hub v0.58.0+).
//!
//! Rows are typed with unknown fields denied, so an export that starts carrying event
//! text is refused instead of stored. Each row is attributed to the stamped machine,
//! the exporting project, the event-log epoch and the content hash of its canonical
//! form. The hub's own stores are only read through the export.

use std::{collections::HashSet, sync::Arc};

use asrv_index::{ScreenItem, ScreenOutcome, ScreenPolicy, screen_item};
use asrv_storage::{AhubConflict, AhubCursorAdvance, AhubEvent, AhubIngest, AhubLoss};
use axum::{
    Extension, Json,
    extract::{Query, State, rejection::JsonRejection},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::legacy_float::{legacy_hashes, legacy_number};
use super::{IngestCounts, MAX_INGEST_ITEMS, error, machine_forbidden, valid_id, valid_project_id};
use crate::{auth::Authenticated, http::AppState, unix_seconds};

pub const AHUB_EXPORT_SCHEMA: &str = "agent-hub.events-export/v1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubBundle {
    pub machine_id: String,
    pub project_id: String,
    pub rows: Vec<AhubRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub losses: Vec<AhubLoss>,
    /// Present only when the collector may move the stored cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<AhubCursor>,
}

impl AhubBundle {
    // Shared with the collector so it never has to print arbitrary server text.
    pub const RECEIPT_SCREENED_CAUSE: &str =
        "an ahub read receipt failed screening under the server's policy";
    pub const RECEIPT_SCREENED_NEXT: &str = "The cursor was kept. Review the built-in secret and PII checks and any denyPaths or piiPatterns in the server's config.json. Once the corrected policy is active, rerun the same push to resume at this page.";
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubCursor {
    pub expected: Option<String>,
    pub next: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubRow {
    pub schema: String,
    pub project_id: String,
    pub epoch: String,
    pub offset: u64,
    pub at: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<AhubUsage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub served_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adec_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adec_applied: Option<bool>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    skills_available_count: Option<SkillCount>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    skills_read_count: Option<SkillCount>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    skills_read_ratio: Option<Option<serde_json::Number>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    skills_available: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    skills_read: Option<Vec<AhubRead>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    specs_covering_count: Option<u8>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    specs_read_count: Option<u8>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    specs_read_ratio: Option<Option<serde_json::Number>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    specs_read: Option<Vec<AhubRead>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    specs_covering: Option<Vec<String>>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    specs_freshness: Option<Vec<SpecFreshness>>,
    pub pii: bool,
    pub private: bool,
}

// Missing receipt fields stay absent on legacy rows. Only ratios may be explicitly
// null, and their null is part of the tagged receipt and its canonical hash.
fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum SkillCount {
    Known(u8),
    Marker(String),
}

#[derive(Clone, Serialize)]
struct AhubRead {
    id: String,
    sha256: String,
}

impl<'de> Deserialize<'de> for AhubRead {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (id, sha256) = id_object(d, "sha256")?;
        Ok(Self { id, sha256 })
    }
}

/// How a covering spec stood against its source when the task was first given it.
/// The producer's order and states are kept as sent.
#[derive(Clone, Serialize)]
struct SpecFreshness {
    id: String,
    state: String,
}

impl<'de> Deserialize<'de> for SpecFreshness {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let (id, state) = id_object(d, "state")?;
        Ok(Self { id, state })
    }
}

// A derived struct decoder would also accept a positional [id, value] array.
// The producer emits only objects with these two named, unique fields.
fn id_object<'de, D: serde::Deserializer<'de>>(
    d: D,
    value_key: &'static str,
) -> Result<(String, String), D::Error> {
    struct IdObject(&'static str);
    impl<'de> serde::de::Visitor<'de> for IdObject {
        type Value = (String, String);

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "an object with id and {}", self.0)
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> Result<Self::Value, M::Error> {
            use serde::de::Error;
            let (mut id, mut value) = (None, None);
            while let Some(key) = map.next_key::<String>()? {
                if key == "id" && id.is_none() {
                    id = Some(map.next_value()?);
                } else if key == self.0 && value.is_none() {
                    value = Some(map.next_value()?);
                } else {
                    return Err(M::Error::custom("invalid receipt object"));
                }
            }
            Ok((
                id.ok_or_else(|| M::Error::missing_field("id"))?,
                value.ok_or_else(|| M::Error::missing_field(self.0))?,
            ))
        }
    }
    d.deserialize_map(IdObject(value_key))
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AhubUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_write_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_tokens: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AhubCursorQuery {
    machine_id: String,
    project_id: String,
}

#[derive(Serialize, Deserialize)]
pub struct AhubCursorState {
    pub cursor: Option<String>,
}

pub fn ahub_source(project_id: &str) -> String {
    format!("ahub:{project_id}")
}

/// Schema, project and stream identity of one exported row.
pub fn ahub_row_valid(row: &AhubRow, project: &str) -> bool {
    row.schema == AHUB_EXPORT_SCHEMA
        && row.project_id == project
        && row.epoch.len() == 32
        && row
            .epoch
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        && row.offset <= i64::MAX as u64
        && row.task_id.is_none_or(|id| id > 0 && id <= i64::MAX as u64)
        && (!row.pii
            || row.event.is_none()
                && row.state.is_none()
                && row.class.is_none()
                && row.provider.is_none()
                && row.served_model.is_none()
                && row.adec_id.is_none()
                && row.adec_applied.is_none())
        && row
            .event
            .as_deref()
            .is_none_or(|event| row.kind == "task" && TASK_EVENTS.contains(&event))
        && row
            .state
            .as_deref()
            .is_none_or(|state| row.kind == "task" && TASK_STATES.contains(&state))
        && row
            .class
            .as_deref()
            .is_none_or(|class| row.kind == "task" && TASK_CLASSES.contains(&class))
        && row
            .provider
            .as_deref()
            .is_none_or(|value| row.kind == "usage" && valid_model_label(value))
        && row
            .served_model
            .as_deref()
            .is_none_or(|value| row.kind == "usage" && valid_model_label(value))
        && row.adec_id.as_deref().is_none_or(|id| {
            row.kind == "route"
                && id.len() == 32
                && id
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
        && (row.adec_applied.is_none() || row.adec_id.is_some())
        && receipt_valid(row)
}

impl AhubRow {
    /// A screened task can hide a review transition. Mark only its starting
    /// byte, since the export does not give the row length. Validate and
    /// screen this range along with the other losses before advancing.
    pub fn screened_task_loss(&self) -> Option<AhubLoss> {
        (self.kind == "task").then(|| AhubLoss {
            epoch: self.epoch.clone(),
            from: self.offset,
            to: self.offset.saturating_add(1),
        })
    }

    pub fn is_read_receipt(&self) -> bool {
        matches!(self.kind.as_str(), "skill_read" | "spec_read")
    }

    /// The exposed and read IDs of a receipt. `None` when it cannot name them:
    /// a private or PII turn, an unobserved inventory, or an export without
    /// covering IDs (agent-hub before v0.66.0).
    pub(crate) fn receipt_ids(&self) -> Option<(&[String], Vec<&str>)> {
        let (exposed, read) = if self.kind == "skill_read" {
            (&self.skills_available, &self.skills_read)
        } else {
            (&self.specs_covering, &self.specs_read)
        };
        let read = read.as_ref()?.iter().map(|read| read.id.as_str()).collect();
        Some((exposed.as_deref()?, read))
    }

    /// The covering IDs whose freshness this receipt records, each with its state.
    pub(crate) fn spec_states(&self) -> impl Iterator<Item = (&str, &str)> {
        self.specs_freshness
            .iter()
            .flatten()
            .map(|entry| (entry.id.as_str(), entry.state.as_str()))
    }
}

fn receipt_valid(row: &AhubRow) -> bool {
    let skill = row.kind == "skill_read";
    let spec = row.kind == "spec_read";
    let has_skill = row.skills_available_count.is_some()
        || row.skills_read_count.is_some()
        || row.skills_read_ratio.is_some()
        || row.skills_available.is_some()
        || row.skills_read.is_some();
    let has_spec = row.specs_covering_count.is_some()
        || row.specs_read_count.is_some()
        || row.specs_read_ratio.is_some()
        || row.specs_read.is_some()
        || row.specs_covering.is_some()
        || row.specs_freshness.is_some();
    if skill != has_skill || spec != has_spec {
        return false;
    }
    if !row.is_read_receipt() {
        return true;
    }
    let hidden = row.pii || row.private;
    if !matches!(row.task_id, Some(1..=9_007_199_254_740_991))
        || row.usage.is_some()
        || row.turn_id.as_deref().is_some_and(|turn| {
            hidden
                || turn.len() > 128
                || !turn.starts_with(|c: char| c.is_ascii_alphanumeric())
                || !turn
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".#_:-".contains(&b))
        })
    {
        return false;
    }
    if skill {
        (hidden || row.turn_id.is_some()) && skill_valid(row, hidden)
    } else {
        spec_valid(row, hidden)
    }
}

fn reads_valid(reads: &[AhubRead], count: u8) -> bool {
    let mut seen = HashSet::new();
    reads.len() == usize::from(count)
        && reads.iter().all(|read| {
            super::valid_sha(&read.id) && super::valid_sha(&read.sha256) && seen.insert(&read.id)
        })
}

fn ratio_matches(ratio: Option<&serde_json::Number>, numerator: u8, denominator: u8) -> bool {
    if denominator == 0 {
        return ratio.is_none();
    }
    // Older collectors can still send a ratio rounded by their JSON parser.
    let expected = f64::from(numerator) / f64::from(denominator);
    ratio
        .and_then(serde_json::Number::as_f64)
        .is_some_and(|value| {
            (0.0..=1.0).contains(&value) && (value - expected).abs() <= f64::EPSILON * expected
        })
}

fn skill_valid(row: &AhubRow, hidden: bool) -> bool {
    let (Some(available), Some(read), Some(ratio)) = (
        &row.skills_available_count,
        &row.skills_read_count,
        &row.skills_read_ratio,
    ) else {
        return false;
    };
    let counts_only =
        row.skills_available.is_none() && row.skills_read.is_none() && ratio.is_none();
    match (available, read) {
        (SkillCount::Marker(a), SkillCount::Marker(r)) => {
            a == "unobserved" && r == "unobserved" && counts_only
        }
        (SkillCount::Known(a), SkillCount::Known(r)) if *a <= 128 && r <= a => {
            if hidden {
                return counts_only;
            }
            let (Some(ids), Some(reads)) = (&row.skills_available, &row.skills_read) else {
                return false;
            };
            let mut inventory = HashSet::new();
            ids.len() == usize::from(*a)
                && ids
                    .iter()
                    .all(|id| super::valid_sha(id) && inventory.insert(id))
                && reads_valid(reads, *r)
                && reads.iter().all(|read| inventory.contains(&read.id))
                && ratio_matches(ratio.as_ref(), *r, *a)
        }
        _ => false,
    }
}

fn spec_valid(row: &AhubRow, hidden: bool) -> bool {
    let (Some(covering), Some(count), Some(ratio)) = (
        row.specs_covering_count,
        row.specs_read_count,
        &row.specs_read_ratio,
    ) else {
        return false;
    };
    if covering > 64 || count > 64 {
        return false;
    }
    if hidden {
        return ratio.is_none()
            && row.specs_read.is_none()
            && row.specs_covering.is_none()
            && row.specs_freshness.is_none();
    }
    let Some(reads) = &row.specs_read else {
        return false;
    };
    if row.turn_id.is_none() && count > 0 || !reads_valid(reads, count) {
        return false;
    }
    // A read outside the covering set is valid and does not raise the ratio.
    let Some(ids) = &row.specs_covering else {
        // Before v0.66.0 the projection omits covering IDs, so only the possible
        // intersection sizes can be checked.
        return row.specs_freshness.is_none()
            && (0..=count.min(covering)).any(|n| ratio_matches(ratio.as_ref(), n, covering));
    };
    let mut inventory = HashSet::new();
    ids.len() == usize::from(covering)
        && ids
            .iter()
            .all(|id| super::valid_sha(id) && inventory.insert(id))
        && {
            let read = reads.iter().filter(|r| inventory.contains(&r.id)).count();
            // No release that rounded ratios accepts this field, so require the exact quotient.
            let expected = (covering > 0).then(|| read as f64 / f64::from(covering));
            ratio.as_ref().and_then(serde_json::Number::as_f64) == expected
        }
        && row.specs_freshness.as_ref().is_none_or(|entries| {
            // Any order and any subset of the covering IDs; distinct IDs bound the length.
            let mut seen = HashSet::new();
            !entries.is_empty()
                && entries.iter().all(|entry| {
                    inventory.contains(&entry.id)
                        && seen.insert(&entry.id)
                        && SPEC_STATES.contains(&entry.state.as_str())
                })
        })
}

const SPEC_STATES: &[&str] = &["fresh", "stale", "unverified", "nonancestor", "unknown"];

const TASK_EVENTS: &[&str] = &[
    "proposed",
    "backlogged",
    "backlog pulled",
    "backlog returned",
    "backlog returned untouched",
    "planned",
    "reserved",
    "released",
    "ready",
    "ready held",
    "blocked",
    "assigned",
    "reassigned",
    "unassigned",
    "escalated",
    "accepted",
    "declined",
    "idle sweep",
    "done",
    "done (checking)",
    "check passed",
    "check failed",
    "check interrupted",
    "check run passed",
    "check run failed",
    "integration requested",
    "integration unresolved",
    "integrated",
    "reviewer changed",
    "reviewer unavailable",
    "arev retry",
    "wait recorded",
    "approved",
    "changes_requested",
    "reopened",
    "cancelled",
    "merge observed",
    "merged outside the hub",
];

const TASK_STATES: &[&str] = &[
    "backlog",
    "proposed",
    "in_progress",
    "in_review",
    "approved",
    "changes_requested",
    "cancelled",
];

const TASK_CLASSES: &[&str] = &[
    "plan",
    "implement",
    "bulk_edit",
    "test",
    "review",
    "summarize",
    "triage",
];

fn valid_model_label(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 160
        && value
            .bytes()
            .next()
            .is_some_and(|byte| byte.is_ascii_alphanumeric())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:/+@-".contains(&byte))
}

pub fn screen_ahub(row: &AhubRow, policy: &ScreenPolicy) -> Result<(), asrv_index::DropCounts> {
    let mut text: Vec<&str> = vec![&row.epoch, &row.at, &row.kind];
    text.extend(row.turn_id.as_deref());
    text.extend(row.provider.as_deref());
    text.extend(row.served_model.as_deref());
    text.extend(row.adec_id.as_deref());
    for count in [&row.skills_available_count, &row.skills_read_count] {
        if let Some(SkillCount::Marker(marker)) = count {
            text.push(marker);
        }
    }
    for ids in [&row.skills_available, &row.specs_covering] {
        text.extend(ids.iter().flatten().map(String::as_str));
    }
    for read in row.skills_read.iter().chain(&row.specs_read).flatten() {
        text.extend([read.id.as_str(), read.sha256.as_str()]);
    }
    for entry in row.specs_freshness.iter().flatten() {
        text.extend([entry.id.as_str(), entry.state.as_str()]);
    }
    match screen_item(
        ScreenItem {
            text: &text,
            paths: &[],
        },
        policy,
    ) {
        ScreenOutcome::Accepted(_) => Ok(()),
        ScreenOutcome::Dropped(counts) => Err(counts),
    }
}

fn content_hash(row: &AhubRow) -> (String, String) {
    let json = serde_json::to_string(row).expect("typed rows serialize");
    (format!("{:x}", Sha256::digest(json.as_bytes())), json)
}

fn replay_hashes(row: &AhubRow) -> Vec<String> {
    if !row.is_read_receipt() {
        return Vec::new();
    }
    // Releases that rounded ratios (0.7.4 and earlier) never stored `specsCovering`
    // or `specsFreshness`.
    let mut row = row.clone();
    row.specs_covering = None;
    row.specs_freshness = None;
    legacy_hashes(&row, |r| {
        r.skills_read_ratio
            .as_mut()
            .or(r.specs_read_ratio.as_mut())
            .and_then(Option::as_mut)
            .is_some_and(legacy_number)
    })
}

pub(crate) async fn ingest_ahub(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    input: Result<Json<AhubBundle>, JsonRejection>,
) -> Response {
    let Json(mut bundle) = match input {
        Ok(bundle) => bundle,
        Err(rejection) if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE => {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "bundle_too_large");
        }
        Err(_) => return error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle"),
    };
    if !valid_id(&bundle.machine_id)
        || !valid_project_id(&bundle.project_id)
        || bundle.rows.len() + bundle.losses.len() > MAX_INGEST_ITEMS
        || !bundle
            .rows
            .iter()
            .all(|row| ahub_row_valid(row, &bundle.project_id))
    {
        return error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle");
    }
    if !identity.can_write_machine(&bundle.machine_id) {
        return machine_forbidden();
    }
    let Ok(policy) = state.write_screen_policy().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable");
    };
    if !super::screen_envelope(&[&bundle.machine_id, &bundle.project_id], &policy) {
        return super::envelope_refusal();
    }
    let response = tokio::task::spawn_blocking(move || {
        let mut counts = IngestCounts::default();
        let mut accepted = Vec::new();
        for row in &bundle.rows {
            match screen_ahub(row, &policy) {
                Ok(()) => accepted.push(row),
                Err(_) if row.is_read_receipt() => {
                    return Ok((
                        StatusCode::BAD_REQUEST,
                        Json(serde_json::json!({
                            "error": "invalid_ahub_bundle",
                            "cause": AhubBundle::RECEIPT_SCREENED_CAUSE,
                            "next": AhubBundle::RECEIPT_SCREENED_NEXT,
                        })),
                    )
                        .into_response());
                }
                Err(dropped) => {
                    bundle.losses.extend(row.screened_task_loss());
                    counts.add_drop(dropped);
                }
            }
        }
        if !bundle.losses.iter().all(AhubLoss::valid) {
            return Ok(error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle"));
        }
        if bundle
            .losses
            .iter()
            .any(|loss| !super::screen_envelope(&[&loss.epoch], &policy))
        {
            return Ok(super::envelope_refusal());
        }
        let hashed: Vec<_> = accepted
            .iter()
            .map(|row| {
                let (sha, json) = content_hash(row);
                (sha, json, replay_hashes(row))
            })
            .collect();
        let events: Vec<AhubEvent<'_>> = accepted
            .iter()
            .zip(&hashed)
            .map(|(row, (sha, json, legacy_sha256))| AhubEvent {
                epoch: &row.epoch,
                offset: row.offset,
                at: &row.at,
                kind: &row.kind,
                task_id: row.task_id,
                turn_id: row.turn_id.as_deref(),
                pii: row.pii,
                private: row.private,
                content_sha256: sha,
                legacy_sha256,
                row: json,
            })
            .collect();
        let source = ahub_source(&bundle.project_id);
        let report = state.storage.ingest_ahub(
            &AhubIngest {
                machine_id: &bundle.machine_id,
                project_id: &bundle.project_id,
                source: &source,
                events: &events,
                losses: &bundle.losses,
                cursor: bundle.cursor.as_ref().map(|cursor| AhubCursorAdvance {
                    expected: cursor.expected.as_deref(),
                    next: &cursor.next,
                }),
            },
            unix_seconds()?,
        )?;
        counts.uploaded = report.uploaded;
        counts.deduped = report.deduped;
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Json(counts).into_response())
    })
    .await;
    match response {
        Ok(Ok(response)) => response,
        Ok(Err(failure)) => match failure.downcast_ref::<AhubConflict>() {
            Some(AhubConflict::Cursor) => error(StatusCode::CONFLICT, "cursor_conflict"),
            Some(AhubConflict::Row) => error(StatusCode::CONFLICT, "entry_conflict"),
            None if failure.downcast_ref::<asrv_index::IndexError>().is_some() => {
                error(StatusCode::BAD_REQUEST, "invalid_ahub_bundle")
            }
            None => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
        },
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

pub(crate) async fn ahub_cursor(
    State(state): State<Arc<AppState>>,
    Extension(identity): Extension<Authenticated>,
    Query(query): Query<AhubCursorQuery>,
) -> Response {
    if !valid_id(&query.machine_id) || !valid_project_id(&query.project_id) {
        return error(StatusCode::BAD_REQUEST, "invalid_cursor_scope");
    }
    if !identity.can_write_machine(&query.machine_id) {
        return machine_forbidden();
    }
    let response = tokio::task::spawn_blocking(move || {
        state
            .storage
            .ahub_cursor(&query.machine_id, &ahub_source(&query.project_id))
    })
    .await;
    match response {
        Ok(Ok(cursor)) => Json(AhubCursorState { cursor }).into_response(),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, "storage_unavailable"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const V058_PAGE: &str =
        include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-page.jsonl");
    const V062_PAGE: &str =
        include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.62.0-page.jsonl");
    const ROTATED_PAGE: &str =
        include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.58.0-rotated.jsonl");

    /// Content hashes of the pre-#115 fixture rows, pinned so optional ADEc fields
    /// never change the hash of a row that lacks them.
    const LEGACY_HASHES: &[&str] = &[
        "391c64f2690ebac0a8dc19a48f3b01ef9d1546cd44eb6e89837c22a5ed9dbe79",
        "e9180d420624c29c893cfafcc6f2536cc08f88dbe3942b352352447ae2125018",
        "5ad0d9f6a0515c1a79ac6451f7efe17338e6697a8d451a4a7206cb700f3f80be",
        "d8d0fdc437c7257971a0ac06a833022299176561031c76d2ece6bc1bc1338678",
        "9ee13ddec23f8cf1eab1282524a5e7a7e45b3ee16530cbc9feefb2a88d4af9fb",
        "9bdfc75e3528b3d1c2a1703b7561fe4ed7723dcb6d4293602c9f93ff9af5c202",
        "e3b545f94f1bcf327e6423e3c5fb0cd8d02799535bab09365cbbc1b97067f112",
        "ef22d6482602f1035f2d2361a533560ca34189178354086b21c4b2b244c59080",
    ];

    #[test]
    fn float_roundtrip_preserves_exported_skill_ratio_bytes_and_hash() {
        let line =
            include_str!("../../../asrv-cli/tests/fixtures/ahub-v0.65.0-one-of-eleven.jsonl")
                .lines()
                .next()
                .unwrap();
        let row: AhubRow = serde_json::from_str(line).unwrap();
        assert!(ahub_row_valid(&row, &row.project_id));
        let (hash, json) = content_hash(&row);
        assert_eq!(json, line);
        assert_eq!(
            hash,
            "9e5fd81461e4649a1dad882ee9e2de3b196e4d97389d807c915a262cd994c1b3"
        );
        assert_eq!(
            replay_hashes(&row),
            ["b27813168bd32d895d54ce8a1b37de98b8609f3e9b3c72e055dee43cbfde3bb3"]
        );
    }

    #[test]
    fn ahub_receipt_ratios_survive_collector_and_server_decoding() {
        for denominator in 1..=128_u8 {
            for numerator in 0..=denominator {
                let wire = (f64::from(numerator) / f64::from(denominator)).to_string();
                let collector: serde_json::Number = serde_json::from_str(&wire).unwrap();
                let server = serde_json::from_str(&collector.to_string()).unwrap();
                for value in [collector, server] {
                    assert_eq!(value.to_string(), wire);
                    assert!(
                        ratio_matches(Some(&value), numerator, denominator),
                        "{wire} -> {value}"
                    );
                }
            }
        }
    }

    #[test]
    fn legacy_fixture_rows_keep_their_content_hashes() {
        let hashes: Vec<String> = V058_PAGE
            .lines()
            .chain(V062_PAGE.lines())
            .chain(ROTATED_PAGE.lines())
            .filter(|line| !line.contains(r#""type":"trailer""#))
            .map(|line| {
                let row: AhubRow = serde_json::from_str(line).unwrap();
                let (hash, json) = content_hash(&row);
                assert_eq!(json, line);
                hash
            })
            .collect();
        assert_eq!(hashes, LEGACY_HASHES);
    }
}

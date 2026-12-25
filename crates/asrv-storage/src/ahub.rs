//! Hub event rows read from `ahub export --format jsonl --read-only`
//! (agent-hub.events-export/v1).
//!
//! Rows are content-free projections of the hub event log: kind, time, task and turn
//! identifiers, token counters and the `pii`/`private` flags. Each row keeps the
//! exporting machine, the hub project, the event-log epoch (the stream identity) and a
//! content hash of the canonical export row.

/// A permanently lost half-open byte range in one hub log. The enclosing
/// ingest batch identifies the project and machine.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AhubLoss {
    pub epoch: String,
    pub from: u64,
    pub to: u64,
}

impl AhubLoss {
    pub fn valid(&self) -> bool {
        self.from < self.to
            && self.to <= i64::MAX as u64
            && self.epoch.len() == 32
            && self
                .epoch
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }
}

/// One event row, keyed by `(project, epoch, offset)`.
pub struct AhubEvent<'a> {
    pub epoch: &'a str,
    pub offset: u64,
    pub at: &'a str,
    pub kind: &'a str,
    pub task_id: Option<u64>,
    pub turn_id: Option<&'a str>,
    pub pii: bool,
    pub private: bool,
    pub content_sha256: &'a str,
    /// Server-computed prior parser hashes, for comparison only.
    pub legacy_sha256: &'a [String],
    /// The canonical export row as JSON.
    pub row: &'a str,
}

// A paged export must not combine results from two versions of the evidence.
// Writers bump this in the same transaction, including loss-only batches and
// richer replays at an existing offset. Keep parameters in first-use order:
// SQLite treats $N as a name, while PostgreSQL treats it as a position.
pub(crate) const BUMP_DATASET: &str =
    "INSERT INTO adec_dataset_revisions (project_id,revision) VALUES ($1,1)
     ON CONFLICT (project_id) DO UPDATE SET revision=adec_dataset_revisions.revision+1";
pub(crate) const DATASET_WINDOW: &str =
    "SELECT COALESCE(MAX(history_floor),0), COALESCE(MAX(revision),0)
     FROM adec_dataset_revisions WHERE project_id=$1";
// Only use after taking the SQLite immediate transaction or PostgreSQL
// index_writer lock. The bump is committed only if evidence changed.
pub(crate) const NEXT_REVISION: &str =
    "SELECT COALESCE(MAX(revision),0)+1 FROM adec_dataset_revisions WHERE project_id=$1";
pub(crate) const ADVANCE_FLOOR: &str =
    "UPDATE adec_dataset_revisions SET history_floor=$1 WHERE project_id=$2 AND history_floor<$1";

/// The project and committed revision shared by all evidence reads in one export.
#[derive(Clone, Copy)]
pub struct DatasetSnapshot<'a> {
    pub project: &'a str,
    pub revision: i64,
}

/// Route events use the export's ID order, then the event's unique log position.
#[derive(Default)]
pub struct AhubRouteKey {
    pub id: String,
    pub epoch: String,
    pub offset: i64,
}

pub struct AhubTaskKey {
    pub machine: String,
    pub epoch: String,
    pub task_id: i64,
}

/// Stored task and usage rows used by the deterministic digest. Task history is retained so
/// the current task state can be reconstructed; the server parses timestamps for windowing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AhubDigestRow {
    pub project_id: String,
    pub machine_id: String,
    pub epoch: String,
    pub offset: i64,
    pub at: String,
    pub kind: String,
    pub task_id: Option<i64>,
    pub row: String,
}

/// Move the stored upstream cursor from `expected` to `next` in the same write.
pub struct AhubCursorAdvance<'a> {
    pub expected: Option<&'a str>,
    pub next: &'a str,
}

pub struct AhubIngest<'a> {
    pub machine_id: &'a str,
    pub project_id: &'a str,
    /// Cursor source, `ahub:<project>`.
    pub source: &'a str,
    pub events: &'a [AhubEvent<'a>],
    pub losses: &'a [AhubLoss],
    pub cursor: Option<AhubCursorAdvance<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AhubConflict {
    /// A row with the same key already has a different content hash.
    Row,
    /// The stored cursor is not the one this collector started from.
    Cursor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AhubReplay {
    KeepStored,
    ReplaceStored,
    Conflict,
}

const REPLAY_FIELDS: &[&str] = &[
    "event",
    "state",
    "class",
    "provider",
    "servedModel",
    "adecId",
    "adecApplied",
    "specsCovering",
];

// Replay is strictly additive. Store a first-appearance revision for each
// added field, bounded by REPLAY_FIELDS regardless of the number of replays.
type Additions = std::collections::BTreeMap<String, i64>;

pub(crate) fn record_additions(
    stamps: Option<&str>,
    previous: &str,
    incoming: &str,
    revision: i64,
) -> crate::Result<String> {
    let mut added: Additions = serde_json::from_str(stamps.unwrap_or("{}"))?;
    let before: serde_json::Value = serde_json::from_str(previous)?;
    let after: serde_json::Value = serde_json::from_str(incoming)?;
    for &field in REPLAY_FIELDS {
        if before.get(field).is_none() && after.get(field).is_some() {
            added.insert(field.to_owned(), revision);
        }
    }
    Ok(serde_json::to_string(&added)?)
}

impl AhubDigestRow {
    pub(crate) fn at_revision(
        mut self,
        stamps: Option<&str>,
        revision: i64,
    ) -> crate::Result<Self> {
        if let Some(stamps) = stamps {
            let added: Additions = serde_json::from_str(stamps)?;
            let mut row: serde_json::Map<String, serde_json::Value> =
                serde_json::from_str(&self.row)?;
            for (field, since) in added {
                if since > revision {
                    row.remove(&field);
                }
            }
            self.row = serde_json::to_string(&row)?;
        }
        Ok(self)
    }
}

/// Classify a hash-mismatched replay across the export enrichments in `REPLAY_FIELDS`.
///
/// The event identity and all existing fields must be unchanged. Optional fields may
/// only grow in one direction; an incoming strict superset enriches the stored row,
/// while an older subset keeps the already richer stored row.
pub(crate) fn classify_ahub_replay(stored: &str, incoming: &str) -> AhubReplay {
    let (Ok(serde_json::Value::Object(mut stored)), Ok(serde_json::Value::Object(mut incoming))) =
        (serde_json::from_str(stored), serde_json::from_str(incoming))
    else {
        return AhubReplay::Conflict;
    };

    let mut stored_only = false;
    let mut incoming_only = false;
    for field in REPLAY_FIELDS {
        match (stored.remove(*field), incoming.remove(*field)) {
            (Some(old), Some(new)) if old != new => return AhubReplay::Conflict,
            (Some(_), None) => stored_only = true,
            (None, Some(_)) => incoming_only = true,
            _ => {}
        }
    }
    if stored != incoming || stored_only && incoming_only {
        AhubReplay::Conflict
    } else if incoming_only {
        AhubReplay::ReplaceStored
    } else {
        AhubReplay::KeepStored
    }
}

impl std::fmt::Display for AhubConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Row => "an ahub event with the same key has different content",
            Self::Cursor => "the stored ahub cursor moved since this export started",
        })
    }
}

impl std::error::Error for AhubConflict {}

pub(crate) fn validate(batch: &AhubIngest<'_>) -> crate::Result<()> {
    let text = |value: &str| {
        !value.trim().is_empty()
            && value.encode_utf16().count() <= 400
            && !value.chars().any(char::is_control)
    };
    let hex = |value: &str, len: usize| {
        value.len() == len
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    let ok = text(batch.machine_id)
        && text(batch.project_id)
        && batch.source == format!("ahub:{}", batch.project_id)
        && batch.losses.iter().all(AhubLoss::valid)
        && batch.events.iter().all(|e| {
            hex(e.epoch, 32)
                && e.offset <= i64::MAX as u64
                && text(e.at)
                && text(e.kind)
                && e.turn_id.is_none_or(text)
                && e.task_id.is_none_or(|id| id > 0 && id <= i64::MAX as u64)
                && hex(e.content_sha256, 64)
        })
        && batch.cursor.as_ref().is_none_or(|c| {
            !c.next.is_empty()
                && c.next.len() <= 64 * 1024
                && c.expected.is_none_or(|e| !e.is_empty())
        });
    if ok {
        Ok(())
    } else {
        Err(asrv_index::IndexError::Invalid("invalid ahub ingest batch").into())
    }
}
